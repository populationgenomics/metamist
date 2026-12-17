// Bypass monaco's default of loading monaco modules from jsdeliver
// this allows us to have stricter CSP rules
import { loader } from '@monaco-editor/react'
import * as monaco from 'monaco-editor'
import EditorWorker from 'monaco-editor/esm/vs/editor/editor.worker?worker'

self.MonacoEnvironment = {
    getWorker: () => new EditorWorker(),
}

loader.config({ monaco })
