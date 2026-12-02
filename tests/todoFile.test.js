import { test } from 'node:test'
import assert from 'node:assert/strict'
import { appendTodoItem, todoBody, withTodoBody } from '../.vitepress/theme/todoFile.js'

const head = '---\nlayout: todo\ntitle: Todo\n---\n'

test('todoBody returns the trimmed Markdown after the frontmatter', () => {
  assert.equal(todoBody(`${head}\n- a\n- b\n\n`), '- a\n- b')
  assert.equal(todoBody(head), '')
})

test('withTodoBody keeps the frontmatter and replaces the body', () => {
  assert.equal(withTodoBody(`${head}\n- old\n`, '  - new\n\n'), `${head}\n- new\n`)
  assert.equal(withTodoBody(`${head}\n- old\n`, ' \n'), head)
  assert.equal(todoBody(withTodoBody(head, '- x')), '- x')
})

test('withTodoBody restores missing frontmatter', () => {
  assert.equal(withTodoBody('- old', '- new'), `${head}\n- new\n`)
})

test('appendTodoItem adds one bullet at the end', () => {
  assert.equal(appendTodoItem('- a\n- b\n\n', '  c '), '- a\n- b\n- c')
  assert.equal(appendTodoItem('', 'first'), '- first')
  assert.equal(withTodoBody(head, appendTodoItem(todoBody(head), 'x')), `${head}\n- x\n`)
})
