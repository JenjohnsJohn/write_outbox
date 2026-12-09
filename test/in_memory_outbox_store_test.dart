import 'package:test/test.dart';
import 'package:write_outbox/write_outbox.dart';

OutboxEntry entry(String id, {int attempts = 0}) => OutboxEntry(
  id: id,
  type: 't',
  payload: const {},
  createdAt: DateTime.utc(2026, 12, 8),
  attempts: attempts,
);

void main() {
  late InMemoryOutboxStore store;

  setUp(() => store = InMemoryOutboxStore());

  test('returns entries in the order they were saved', () async {
    await store.put(entry('b'));
    await store.put(entry('a'));
    await store.put(entry('c'));

    expect((await store.loadAll()).map((e) => e.id), ['b', 'a', 'c']);
  });

  test('a replaced entry keeps its place', () async {
    await store.put(entry('a'));
    await store.put(entry('b'));
    await store.put(entry('a', attempts: 1));

    final all = await store.loadAll();
    expect(all.map((e) => e.id), ['a', 'b']);
    expect(all.first.attempts, 1);
  });

  test('removes an entry and ignores an unknown id', () async {
    await store.put(entry('a'));
    await store.remove('a');
    await store.remove('never-there');

    expect(await store.loadAll(), isEmpty);
  });

  test('hands out a copy of the list', () async {
    await store.put(entry('a'));
    (await store.loadAll()).clear();

    expect(await store.loadAll(), hasLength(1));
  });
}
