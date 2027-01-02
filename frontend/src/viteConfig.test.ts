// @vitest-environment node
/**
 * Contract tests for the HTML-comment strip in `vite.config.ts` — the build
 * transform that keeps developer comments out of the served index document
 * (finding obs-served-html-comment-internal-paths).
 *
 * Vite copies `index.html` into the bundle with its comments intact, and the
 * backend serves that document at the site root and on every SPA deep link, so
 * the rationale written for the repository's own readers would otherwise reach
 * every browser. The cases below pin three things: the pure strip removes single
 * and multi-line comments while leaving the doctype, tags, attribute values and
 * text untouched (and leaves no blank line where a comment stood), the plugin is
 * registered for `build` only with a `post` transform that delegates to that
 * strip, and the real `index.html` keeps its developer comment in the source
 * while its stripped form carries no `<!--` and keeps the shell's elements.
 */
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';

import { stripHtmlComments, stripHtmlCommentsPlugin } from '../vite.config';

describe('stripHtmlComments', () => {
  it('removes whole-line single-line and multi-line comments and leaves the document intact', () => {
    const html = [
      '<!doctype html>',
      '<!-- single-line comment -->',
      '<html lang="en">',
      '  <head>',
      '    <!--',
      '      multi-line comment',
      '    -->',
      '    <meta charset="utf-8" />',
      '    <title>Fleetview</title>',
      '  </head>',
      '  <body>',
      '    <div id="root"></div>',
      '    <p data-keep="yes">Text survives.</p>',
      '  </body>',
      '</html>',
    ].join('\n');

    const stripped = stripHtmlComments(html);

    expect(stripped).toBe(
      [
        '<!doctype html>',
        '<html lang="en">',
        '  <head>',
        '    <meta charset="utf-8" />',
        '    <title>Fleetview</title>',
        '  </head>',
        '  <body>',
        '    <div id="root"></div>',
        '    <p data-keep="yes">Text survives.</p>',
        '  </body>',
        '</html>',
      ].join('\n'),
    );
    expect(stripped).toContain('<!doctype html>');
    expect(stripped).toContain('<meta charset="utf-8" />');
    expect(stripped).toContain('data-keep="yes"');
    expect(stripped).toContain('Text survives.');
    expect(stripped).not.toContain('<!--');
    expect(stripped).not.toMatch(/\n[ \t]*\n/);
  });

  it.each([
    { name: 'inline', html: '<p>before<!-- hidden -->after</p>', expected: '<p>beforeafter</p>' },
    {
      name: 'multi-line',
      html: '<div><!--\n  multi-line\n  inline\n--></div>',
      expected: '<div></div>',
    },
  ])('removes the $name comment that shares a line with markup', ({ html, expected }) => {
    expect(stripHtmlComments(html)).toBe(expected);
  });

  it.each([
    { name: 'lowercase doctype', html: '<!doctype html>' },
    { name: 'uppercase doctype', html: '<!DOCTYPE html>' },
    {
      name: 'doctype followed by the html element',
      html: '<!doctype html>\n<html lang="en"></html>\n',
    },
  ])('leaves the $name untouched rather than treating it as a comment', ({ html }) => {
    expect(stripHtmlComments(html)).toBe(html);
  });
});

describe('stripHtmlCommentsPlugin', () => {
  it('is build-only and its post transform strips comments through stripHtmlComments', async () => {
    const plugin = stripHtmlCommentsPlugin();

    expect(plugin.name).toBe('fleetview:strip-html-comments');
    expect(plugin.apply).toBe('build');

    const hook = plugin.transformIndexHtml;
    if (typeof hook !== 'object' || hook === null || !('handler' in hook)) {
      throw new Error('expected the plugin to register its HTML transform in object form');
    }
    expect(hook.order).toBe('post');

    const html = '<!doctype html>\n<!--\n  internal rationale\n-->\n<html lang="en"></html>\n';
    // Vite binds its plugin context as `this` during a build; the handler reads
    // nothing from it, so the test supplies none.
    const transformed = await hook.handler.call(undefined as never, html, {
      path: '/',
      filename: 'index.html',
    });

    expect(transformed).toBe('<!doctype html>\n<html lang="en"></html>\n');
    expect(transformed).toBe(stripHtmlComments(html));
  });
});

describe('frontend/index.html', () => {
  const source = readFileSync(fileURLToPath(new URL('../index.html', import.meta.url)), 'utf8');

  it('keeps the developer rationale in the source document', () => {
    expect(source).toContain('<!--');
    expect(source).toContain('src/styles/tokens.css');
    expect(source).toContain('src/main.tsx');
    expect(source).toMatch(/\(plan\s+0\.6\.5\)/);
    expect(source).toContain('(plan 0.14.2)');
  });

  it('strips every comment from the document the build emits', () => {
    const stripped = stripHtmlComments(source);

    expect(stripped).not.toContain('<!--');
    expect(stripped).not.toContain('tokens.css');
    expect(stripped).not.toContain('0.6.5');
    expect(stripped).not.toContain('0.14.2');
    expect(stripped).not.toContain('plan');
    expect(stripped).not.toMatch(/\n[ \t]*\n/);
    expect(stripped).toMatch(/^<!doctype html>\n<html lang="en">\n/);
    expect(stripped).toContain('<title>Fleetview</title>');
    expect(stripped).toContain('<div id="root"></div>');
    expect(stripped).toContain('<script type="module" src="/src/main.tsx"></script>');
    expect(stripped).toContain('<noscript>');
  });
});
