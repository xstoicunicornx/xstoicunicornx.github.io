import { test } from 'node:test'
import assert from 'node:assert/strict'
import { advanceItem, advanceLabel, setItemStatus, setTaskChecked } from '../.vitepress/theme/actions.js'
import { parseItemFile, renderItemFile, today } from '../.vitepress/theme/itemFile.js'
import { baseFields, decodePut, fakeRepo, fileFor, gh, itemFor } from './helpers.js'

test('advance button labels', () => {
  const label = (status, archived = false) => advanceLabel({ ...baseFields, status, archived })
  assert.equal(label('todo'), 'Queued')
  assert.equal(label('queued'), 'Active')
  assert.equal(label('active'), 'Done')
  assert.equal(label('done'), 'Archive')
  assert.equal(label('cancelled'), 'Archive')
  assert.equal(label('done', true), null)
})

for (const [from, to, dateField] of [
  ['todo', 'queued', null],
  ['queued', 'active', 'activated'],
  ['active', 'done', 'completed']
]) {
  test(`advance ${from} to ${to}`, async () => {
    const fields = { ...baseFields, status: from, activated: from === 'active' ? '2026-11-02' : null }
    const calls = fakeRepo(renderItemFile(fields, 'keep me'))
    const result = await advanceItem(gh, itemFor(fields))

    const put = decodePut(calls)
    const written = parseItemFile(put.text)
    assert.equal(put.sha, 'S1')
    assert.match(put.message, new RegExp(`^Move item 7 to ${to}: `))
    assert.equal(written.fields.status, to)
    if (dateField) assert.equal(written.fields[dateField], today())
    assert.equal(written.fields.title, baseFields.title)
    assert.equal(written.description, 'keep me')
    assert.deepEqual(result.files, { 'items/7.md': put.text })
    assert.equal(result.commitUrl, 'C')
  })
}

test('advance keeps an existing status date', async () => {
  const fields = { ...baseFields, status: 'queued', activated: '2026-01-01' }
  const calls = fakeRepo(renderItemFile(fields, ''))
  await advanceItem(gh, itemFor(fields))
  assert.equal(parseItemFile(decodePut(calls).text).fields.activated, '2026-01-01')
})

for (const status of ['done', 'cancelled']) {
  test(`archiving a ${status} item moves the file in one commit`, async () => {
    const fields = {
      ...baseFields,
      status,
      completed: status === 'done' ? '2026-11-04' : null,
      cancelled: status === 'cancelled' ? '2026-11-05' : null
    }
    const text = renderItemFile(fields, 'body')
    const calls = fakeRepo(text)
    const result = await advanceItem(gh, itemFor(fields))

    const tree = calls.find((c) => c.path === '/repos/o/r/git/trees').body
    assert.equal(tree.base_tree, 'TREE')
    assert.deepEqual(tree.tree, [
      { path: 'items/archive/7.md', mode: '100644', type: 'blob', content: text },
      { path: 'items/7.md', mode: '100644', type: 'blob', sha: null }
    ])
    assert.deepEqual(calls.find((c) => c.path === '/repos/o/r/git/commits').body.parents, ['HEAD'])
    assert.equal(calls.find((c) => c.method === 'PATCH').body.sha, 'NEWC')
    assert.equal(calls.filter((c) => c.method === 'PUT').length, 0)
    assert.deepEqual(result.files, { 'items/7.md': null, 'items/archive/7.md': text })
    assert.equal(result.commitUrl, 'C2')
  })
}

test('setItemStatus jumps straight to any status', async () => {
  const calls = fakeRepo(renderItemFile(baseFields, 'keep me'))
  const result = await setItemStatus(gh, itemFor(baseFields), 'done')

  const put = decodePut(calls)
  const written = parseItemFile(put.text)
  assert.match(put.message, /^Move item 7 to done: /)
  assert.equal(written.fields.status, 'done')
  assert.equal(written.fields.completed, today())
  assert.equal(written.fields.activated, null)
  assert.equal(written.description, 'keep me')
  assert.deepEqual(result.files, { 'items/7.md': put.text })
  assert.equal(result.text, 'Moved item 7 to done.')
})

test('setItemStatus can move an item back, keeping its dates', async () => {
  const fields = { ...baseFields, status: 'done', activated: '2026-11-02', completed: '2026-11-04' }
  const calls = fakeRepo(renderItemFile(fields, ''))
  await setItemStatus(gh, itemFor(fields), 'todo')
  const written = parseItemFile(decodePut(calls).text).fields
  assert.equal(written.status, 'todo')
  assert.equal(written.completed, '2026-11-04')
})

test('setItemStatus stops without committing when GitHub has a different status', async () => {
  const calls = fakeRepo(fileFor({ status: 'queued' }))
  await assert.rejects(setItemStatus(gh, itemFor(baseFields), 'done'), /is queued on GitHub but todo here/)
  assert.equal(calls.filter((c) => c.method !== 'GET').length, 0)
})

test('advancing stops without committing when GitHub has a different status', async () => {
  const calls = fakeRepo(fileFor({ status: 'queued' }))
  await assert.rejects(advanceItem(gh, itemFor(baseFields)), /is queued on GitHub but todo here/)
  assert.equal(calls.filter((c) => c.method !== 'GET').length, 0)
})

test('actions stop when the file is gone', async () => {
  fakeRepo(null)
  await assert.rejects(advanceItem(gh, itemFor(baseFields)), /no longer on GitHub/)
})

test('archiving reports a repo that moved on mid-commit', async () => {
  const fields = { ...baseFields, status: 'done', completed: '2026-11-04' }
  const text = renderItemFile(fields, '')
  const calls = fakeRepo(text)
  const route = globalThis.fetch
  globalThis.fetch = async (url, opts) =>
    opts.method === 'PATCH' ? { status: 422, json: async () => ({}) } : route(url, opts)
  await assert.rejects(advanceItem(gh, itemFor(fields)), /repo changed while archiving/)
  assert.ok(calls.length > 0)
})

test('setTaskChecked commits the toggled task and keeps the rest', async () => {
  const description = 'notes\n\n- [ ] a\n- [x] b'
  const fields = { ...baseFields, links: ['https://x.example'] }
  const calls = fakeRepo(renderItemFile(fields, description))
  const result = await setTaskChecked(gh, { ...itemFor(fields), description }, 2, true)

  const put = decodePut(calls)
  const written = parseItemFile(put.text)
  assert.equal(put.sha, 'S1')
  assert.match(put.message, /^Check a task in item 7: /)
  assert.equal(written.description, 'notes\n\n- [x] a\n- [x] b')
  assert.deepEqual(written.fields, fields)
  assert.deepEqual(result.files, { 'items/7.md': put.text })
  assert.equal(result.text, 'Checked a task in item 7.')

  const again = fakeRepo(renderItemFile(fields, description))
  await setTaskChecked(gh, { ...itemFor(fields), description }, 3, false)
  assert.match(decodePut(again).message, /^Uncheck a task in item 7: /)
  assert.equal(parseItemFile(decodePut(again).text).description, 'notes\n\n- [ ] a\n- [ ] b')
})

test('setTaskChecked stops without committing when the description changed on GitHub', async () => {
  const calls = fakeRepo(fileFor({}, '- [ ] a\n- [ ] new'))
  await assert.rejects(
    setTaskChecked(gh, { ...itemFor(baseFields), description: '- [ ] a' }, 0, true),
    /has changed on GitHub/
  )
  assert.equal(calls.filter((c) => c.method !== 'GET').length, 0)
})

test('setTaskChecked stops when the line is not a task', async () => {
  const calls = fakeRepo(fileFor({}, 'text'))
  await assert.rejects(setTaskChecked(gh, { ...itemFor(baseFields), description: 'text' }, 0, true), /is not a task/)
  assert.equal(calls.filter((c) => c.method !== 'GET').length, 0)
})
