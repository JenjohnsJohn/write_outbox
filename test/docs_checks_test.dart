@TestOn('vm')
library;

import 'dart:io';

import 'package:test/test.dart';

// The README ("Development") and CONTRIBUTING.md ("Setting up") each show
// the commands to run before a pull request and say CI runs them. This
// reads the three files and compares the lists, so a step added to the
// workflow cannot be left out of the docs again (`dart pub publish
// --dry-run` was missing from both).
//
// Only one-line `run:` steps are read. A step written as a block
// (`run: |`) is not seen and makes the count tests below fail.
//
// The job `score` (pana) is compared too: CONTRIBUTING shows its two
// commands with the pinned version, and both files call it the second job.

const _workflow = '.github/workflows/ci.yml';

/// The lines of the job [name], without the line that starts it.
List<String> _job(String name) {
  final lines = File(_workflow).readAsLinesSync();
  final start = lines.indexOf('  $name:');
  if (start < 0) fail('no job "$name" in $_workflow');
  final rest = lines.sublist(start + 1);
  final next = rest.indexWhere((line) => RegExp(r'^  \S').hasMatch(line));
  return next < 0 ? rest : rest.sublist(0, next);
}

/// The names of the jobs, in the workflow's order.
List<String> _jobNames() {
  final lines = File(_workflow).readAsLinesSync();
  final start = lines.indexOf('jobs:');
  if (start < 0) fail('no "jobs:" in $_workflow');
  return [
    for (final line in lines.skip(start + 1))
      if (RegExp(r'^  [\w-]+:$').hasMatch(line))
        line.trim().replaceFirst(':', ''),
  ];
}

/// The steps of the job [name] that run a command: the command and
/// whether the step is limited to the stable SDK.
List<({String command, bool stableOnly})> _steps([String name = 'verify']) {
  final steps = <({String command, bool stableOnly})>[];
  var stableOnly = false;
  for (final line in _job(name)) {
    final text = line.trim();
    if (text.startsWith('- ')) stableOnly = false;
    if (text == "if: matrix.sdk == 'stable'") stableOnly = true;
    final run = RegExp(r'^(?:- )?run: (.+)$').firstMatch(text);
    if (run != null) {
      steps.add((command: run.group(1)!, stableOnly: stableOnly));
    }
  }
  return steps;
}

/// The lines of an `sh` block under [heading] in [path]: the first one,
/// or the one after [skip] others.
List<String> _block(String path, String heading, {int skip = 0}) {
  final lines = File(path).readAsLinesSync();
  final start = lines.indexOf(heading);
  if (start < 0) fail('no "$heading" in $path');
  final nextHeading = lines.indexWhere(
    (line) => line.startsWith('## '),
    start + 1,
  );
  var from = start;
  for (var block = 0; ; block++) {
    final open = lines.indexOf('```sh', from);
    final close = open < 0 ? -1 : lines.indexOf('```', open);
    if (open < 0 || close < 0 || (nextHeading >= 0 && open > nextHeading)) {
      fail('no sh block number ${skip + 1} under "$heading" in $path');
    }
    if (block == skip) return lines.sublist(open + 1, close);
    from = close + 1;
  }
}

/// The text of [path] with every line end and run of spaces as one space,
/// so a sentence can be looked for across the lines it is wrapped over.
String _flat(String path) =>
    File(path).readAsStringSync().replaceAll(RegExp(r'\s+'), ' ');

void main() {
  final steps = _steps();
  final commands = [for (final step in steps) step.command];

  test('the workflow has the eight one-line steps this file reads', () {
    final runs = _job('verify').where((line) => line.contains('run:'));
    expect(runs, hasLength(8));
    expect(commands, hasLength(8));
    expect(commands.first, 'dart pub get');
    expect(commands, contains('dart test'));
  });

  test('the README lists the commands CI runs, in CI\'s order', () {
    expect(_block('README.md', '## Development'), commands);
  });

  test('CONTRIBUTING lists the commands CI runs, in CI\'s order', () {
    expect(_block('CONTRIBUTING.md', '## Setting up'), commands);
  });

  test('the format, the tests compiled to JavaScript, the docs and the '
      'publish check run on stable only', () {
    expect(
      [
        for (final step in steps)
          if (step.stableOnly) step.command,
      ],
      [
        'dart format --output=none --set-exit-if-changed .',
        'dart test -p node',
        'dart doc --dry-run',
        'dart pub publish --dry-run',
      ],
    );
  });

  test('both SDKs of the matrix analyze, test and run the example', () {
    expect(
      [
        for (final step in steps)
          if (!step.stableOnly) step.command,
      ],
      [
        'dart pub get',
        'dart analyze --fatal-infos',
        'dart test',
        'dart run example/write_outbox_example.dart',
      ],
    );
    expect(
      _job('verify').map((line) => line.trim()),
      contains("sdk: ['3.10', stable]"),
    );
  });

  test('the oldest SDK of the matrix is the one pubspec.yaml allows', () {
    expect(File('pubspec.yaml').readAsLinesSync(), contains('  sdk: ^3.10.0'));
    expect(
      File('CONTRIBUTING.md').readAsStringSync(),
      contains('Dart 3.10 or newer'),
    );
  });

  group('the job that checks the pub.dev score', () {
    final score = _steps('score');
    final scoreCommands = [for (final step in score) step.command];

    test('is the second of two jobs', () {
      expect(_jobNames(), ['verify', 'score']);
    });

    test('has two one-line steps: install pana, check the score', () {
      final runs = _job('score').where((line) => line.contains('run:'));
      expect(runs, hasLength(2));
      expect(scoreCommands, hasLength(2));
      expect(scoreCommands.first, startsWith('dart pub global activate pana '));
      expect(scoreCommands.last, startsWith('dart pub global run pana '));
    });

    test('installs one exact version of pana', () {
      final version = scoreCommands.first.split(' ').last;
      expect(version, matches(RegExp(r'^\d+\.\d+\.\d+$')));
    });

    test('fails on the first lost point and looks at this directory', () {
      final words = scoreCommands.last.split(' ');
      final option = words.indexOf('--exit-code-threshold');
      expect(option, greaterThan(0));
      expect(words[option + 1], '0');
      expect(words.last, '.');
    });

    test('runs on stable, once, with no step left to one SDK', () {
      final lines = _job('score').map((line) => line.trim());
      expect(lines, contains('sdk: stable'));
      expect(lines.where((line) => line.startsWith('matrix:')), isEmpty);
      expect(score.where((step) => step.stableOnly), isEmpty);
    });

    test('CONTRIBUTING shows its two commands, with the pinned version', () {
      expect(
        _block('CONTRIBUTING.md', '## Setting up', skip: 1),
        scoreCommands,
      );
    });

    test('the README shows one list only, the steps of the first job', () {
      expect(
        () => _block('README.md', '## Development', skip: 1),
        throwsA(isA<TestFailure>()),
      );
    });

    test('both files call it the second job and link pana', () {
      const sentence =
          'A second job runs [pana](https://pub.dev/packages/pana)';
      expect(_flat('README.md'), contains(sentence));
      expect(_flat('CONTRIBUTING.md'), contains(sentence));
    });

    test('the README says where the pana commands are compared', () {
      expect(
        _flat('README.md'),
        contains(
          'and the pana commands in CONTRIBUTING.md with the second job',
        ),
      );
    });
  });
}
