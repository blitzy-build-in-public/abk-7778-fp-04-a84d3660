import js from '@eslint/js'
import reactHooks from 'eslint-plugin-react-hooks'
import globals from 'globals'
import tseslint from 'typescript-eslint'

/**
 * ESLint 10 flat configuration for the Fleetview dashboard — the file `npm run lint`
 * (`eslint . --max-warnings 0`) runs, and the gate AAP 0.14.2 sets: TypeScript passes
 * `tsc --noEmit` and `eslint` with zero warnings.
 *
 * The pinned toolchain is the whole plugin set: `@eslint/js`, `typescript-eslint` and
 * `eslint-plugin-react-hooks` (AAP 0.5.4). No formatting plugin and no other ESLint
 * plugin is a dependency; formatting is enforced by CI, not by lint.
 *
 * Warnings are failures here (`--max-warnings 0`), so the rules added below are set to
 * `error` rather than `warn`. They are the ones the plan names, each carrying the clause
 * it comes from.
 */
export default [
  // Build output, coverage reports and installed dependencies are never linted. Flat
  // config carries its own ignores, so the package has no .eslintignore.
  { ignores: ['dist/', 'coverage/', 'node_modules/'] },

  js.configs.recommended,

  // The type-aware preset is what makes "no `any` in application code" (AAP 0.14.1)
  // checkable: it supplies the parser, the plugin and the rules that need type
  // information.
  ...tseslint.configs.recommendedTypeChecked,

  {
    // `projectService` is the typescript-eslint 8 mechanism that resolves each linted
    // file through the tsconfig that includes it, so src/, vite.config.ts and
    // vitest.config.ts all take their types from the single tsconfig.json.
    languageOptions: {
      parserOptions: {
        projectService: true,
        tsconfigRootDir: import.meta.dirname,
      },
    },
  },

  {
    // This config file is plain JavaScript and tsconfig.json does not include it, so
    // the project service has no project for it: the type-aware rules would fail on it.
    ...tseslint.configs.disableTypeChecked,
    files: ['**/*.js'],
  },

  // rules-of-hooks plus the plugin's React Compiler ruleset, in the flat-config shape
  // the plugin exports (`configs.flat.recommended`). It also registers the
  // `react-hooks` plugin that the rules block below configures.
  reactHooks.configs.flat.recommended,

  {
    files: ['**/*.{ts,tsx}'],
    rules: {
      // AAP 0.14.1: no `any` in application code.
      '@typescript-eslint/no-explicit-any': 'error',

      // Required by `verbatimModuleSyntax`: a type imported as a value would be carried
      // into the bundle.
      '@typescript-eslint/consistent-type-imports': 'error',

      // The preset already sets this to error with no options; restated so the severity
      // the modules are held to is legible here and cannot drift with a preset upgrade.
      '@typescript-eslint/no-unused-vars': 'error',

      // Failures reach the operator through Toast and StateMessage (AAP 0.7.5), never
      // the console; a debug `console.log` left in a shipped screen is noise in
      // devtools. `warn` and `error` stay allowed for genuinely exceptional paths.
      'no-console': ['error', { allow: ['warn', 'error'] }],

      // The plugin's preset raises this as a warning. Because `--max-warnings 0` already
      // fails a warning in CI, the difference only shows in an editor — where an
      // unlisted dependency in a `useStream` effect is exactly the class of bug that
      // breaks reconnection.
      'react-hooks/exhaustive-deps': 'error',
    },
  },

  {
    // The SPA runs in a browser. `globals.node` is deliberately not applied to src: a
    // stray `process.env` read would otherwise lint clean and then throw at runtime, and
    // no secret may reach the bundle at all (AAP 0.4.7).
    files: ['src/**/*.{ts,tsx}'],
    languageOptions: { globals: { ...globals.browser } },
  },

  {
    // The build and test configuration files run under Node.
    files: ['vite.config.ts', 'vitest.config.ts', 'eslint.config.js'],
    languageOptions: { globals: { ...globals.node } },
  },
]
