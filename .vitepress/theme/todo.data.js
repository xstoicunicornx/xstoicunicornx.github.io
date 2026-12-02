import fs from 'node:fs'
import { todoBody } from './todoFile.js'

// The todo list as built, so the page can tell when a saved edit is live.
export default {
  watch: ['../../todo.md'],
  load([file]) {
    return { body: file ? todoBody(fs.readFileSync(file, 'utf-8')) : '' }
  }
}
