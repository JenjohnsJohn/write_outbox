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
// Only one-line `run:` steps of the job `verify` are read. A step written
// as a block (`run: |`) is not seen and makes the count test below fail.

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

/// The steps of the job `verify` that run a command: the command and
/// whether the step is limited to the stable SDK.
List<({String command, bool stableOnly})> _steps() {
  final steps = <({String command, bool stableOnly})>[];
  var stableOnly = false;
  for (final line in _job('verify')) {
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

/// The lines of the first `sh` block under [heading] in [path].
List<String> _block(String path, String heading) {
  final lines = File(path).readAsLinesSync();
  final start = lines.indexOf(heading);
  if (start < 0) fail('no "$heading" in $path');
  final open = lines.indexOf('```sh', start);
  final close = lines.indexOf('```', open);
  final nextHeading = lines.indexWhere(
    (line) => line.startsWith('## '),
    start + 1,
  );
  if (open < 0 || close < 0 || (nextHeading >= 0 && open > nextHeading)) {
    fail('no sh block under "$heading" in $path');
  }
  return lines.sublist(open + 1, close);
}

void main() {
  final steps = _steps();
  final commands = [for (final step in steps) step.command];

  test('the workflow has the seven one-line steps this file reads', () {
    final runs = _job('verify').where((line) => line.contains('run:'));
    expect(runs, hasLength(7));
    expect(commands, hasLength(7));
    expect(commands.first, 'dart pub get');
    expect(commands, contains('dart test'));
  });

  test('the README lists the commands CI runs, in CI\'s order', () {
    expect(_block('README.md', '## Development'), commands);
  });

  test('CONTRIBUTING lists the commands CI runs, in CI\'s order', () {
    expect(_block('CONTRIBUTING.md', '## Setting up'), commands);
  });

  test('the format, the docs and the publish check run on stable only', () {
    expect(
      [
        for (final step in steps)
          if (step.stableOnly) step.command,
      ],
      [
        'dart format --output=none --set-exit-if-changed .',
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
}
