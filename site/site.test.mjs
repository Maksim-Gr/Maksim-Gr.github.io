import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { parseFrontMatter, readPosts } from './posts.mjs';
import { checkLinks } from './check-links.mjs';

const site = path.dirname(fileURLToPath(import.meta.url));
const source = (extra = '', body = 'Opening paragraph.') => `---
title: "Example: a post"
date: 2026-10-10
description: An example
tags: [clickhouse, kafka]
${extra}
---
${body}
`;

function fixture(t) {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'blog-test-'));
  t.after(() => fs.rmSync(root, { recursive: true, force: true }));
  fs.mkdirSync(path.join(root, 'posts'));
  fs.mkdirSync(path.join(root, 'site'));
  return root;
}

function post(root, dir, content) {
  const folder = path.join(root, 'posts', dir);
  fs.mkdirSync(folder, { recursive: true });
  fs.writeFileSync(path.join(folder, 'post.md'), content);
  return folder;
}

test('YAML supports README comments, quoted tags, escapes, and CRLF', () => {
  const { meta } = parseFrontMatter(source('series: Inside ClickHouse # optional\npart: 1 # required\ndraft: false # publish').replaceAll('\n', '\r\n'));
  assert.equal(meta.part, 1);
  assert.equal(meta.series, 'Inside ClickHouse');
  assert.equal(meta.draft, false);
  const quoted = parseFrontMatter(source().replace('[clickhouse, kafka]', '["clickhouse", "kafka"]'));
  assert.deepEqual(quoted.meta.tags, ['clickhouse', 'kafka']);
  assert.equal(parseFrontMatter(source().replace('An example', '"An \\"example\\" # here"')).meta.description, 'An "example" # here');
});

test('invalid metadata fails with a source filename', () => {
  for (const invalid of [
    source().replace('2026-10-10', '2026-02-30'),
    source().replace('[clickhouse, kafka]', 'clickhouse'),
    source().replace('[clickhouse, kafka]', 'null'),
    source('series: Series\npart: 0'),
    source('series: Series\npart: 1.5'),
    source('part: 1'),
    source('draft: "false"'),
    source().replace('title: "Example: a post"', 'title: ""'),
    source().replace('description: An example', 'description: false'),
  ]) assert.throws(() => parseFrontMatter(invalid, 'broken/post.md'), /broken\/post\.md:/);
});

test('collection rejects post, topic, and series collisions including drafts', (t) => {
  const root = fixture(t);
  const first = post(root, '2026-10-10-example', source());
  const second = post(root, '2026-10-11-example', source('draft: true'));
  assert.throws(() => readPosts(path.join(root, 'posts')), /duplicate post slug/);
  fs.renameSync(second, path.join(root, 'posts', '2026-10-11-other'));
  fs.writeFileSync(path.join(first, 'post.md'), source().replace('clickhouse, kafka', 'C++'));
  fs.writeFileSync(path.join(root, 'posts', '2026-10-11-other', 'post.md'), source().replace('clickhouse, kafka', 'C#'));
  assert.throws(() => readPosts(path.join(root, 'posts')), /topic slug collision/);
  for (const dir of fs.readdirSync(path.join(root, 'posts'))) {
    fs.writeFileSync(path.join(root, 'posts', dir, 'post.md'), source('series: Series\npart: 1\ndraft: true'));
  }
  assert.throws(() => readPosts(path.join(root, 'posts')), /duplicate part/);
});

test('build and exporter agree on drafts, series, assets, and explicit tags', (t) => {
  const root = fixture(t);
  const isolatedSite = path.join(root, 'site');
  for (const file of ['build.mjs', 'devto.mjs', 'posts.mjs', 'style.css', 'static']) {
    fs.cpSync(path.join(site, file), path.join(isolatedSite, file), { recursive: true });
  }
  fs.symlinkSync(path.join(site, 'node_modules'), path.join(isolatedSite, 'node_modules'), 'dir');
  const folder = post(root, '2026-10-10-example', source('series: Example\npart: 1 # comment',
    '![Image](images/chart.svg)\n\n[Next](/posts/next/)\n\n## Details\n\n[SQL](sample.sql)'));
  fs.mkdirSync(path.join(folder, 'images'));
  fs.writeFileSync(path.join(folder, 'images/chart.svg'), '<svg xmlns="http://www.w3.org/2000/svg"/>');
  fs.writeFileSync(path.join(folder, 'sample.sql'), 'SELECT 1;');
  const downloads = {
    'evidence/sample.pcapng': Buffer.from([0x0a, 0x0d, 0x0d, 0x0a]),
    'src/main/kotlin/Producer.kt': Buffer.from('fun main() = println("wire")'),
    'client/main.go': Buffer.from('package main'),
    'client/go.mod': Buffer.from('module example.com/wire'),
    'experiment.md': Buffer.from('Run the lab.'),
    'build.gradle.kts': Buffer.from('plugins { application }'),
  };
  for (const [file, bytes] of Object.entries(downloads)) {
    fs.mkdirSync(path.dirname(path.join(folder, file)), { recursive: true });
    fs.writeFileSync(path.join(folder, file), bytes);
  }
  for (const directory of ['build', '.gradle']) {
    fs.mkdirSync(path.join(folder, directory));
    fs.writeFileSync(path.join(folder, directory, 'cache.json'), '{}');
  }
  post(root, '2026-10-11-next', source('series: Example\npart: 2\ndraft: true # unpublished'));
  const run = (script, ...args) => execFileSync(process.execPath, [path.join(isolatedSite, script), ...args], { encoding: 'utf8' });
  run('build.mjs');
  const out = path.join(isolatedSite, '_site');
  for (const [file, bytes] of Object.entries(downloads)) {
    assert.deepEqual(fs.readFileSync(path.join(out, 'posts/example', file)), bytes);
  }
  for (const directory of ['build', '.gradle']) {
    assert.equal(fs.existsSync(path.join(out, 'posts/example', directory)), false);
  }
  const home = fs.readFileSync(path.join(out, 'index.html'), 'utf8');
  assert.match(home, /src="\/posts\/example\/images\/chart.svg\?v=[a-f0-9]{12}"/);
  assert.match(home, /coming soon/);
  assert.match(home, /href="\/series\/">Series<\/a>/);
  assert.match(home, /Part 1 of <a href="\/series\/example\/">Example<\/a>/);
  assert.match(fs.readFileSync(path.join(out, 'series/index.html'), 'utf8'), /href="\/series\/example\/">Example<\/a>/);
  const landing = fs.readFileSync(path.join(out, 'series/example/index.html'), 'utf8');
  assert.match(landing, /planned/);
  assert.doesNotMatch(landing, /href="\/posts\/next\//);
  assert.match(fs.readFileSync(path.join(out, 'posts/example/index.html'), 'utf8'), /href="\/series\/example\//);
  assert.equal(fs.existsSync(path.join(out, 'posts/next/index.html')), false);
  assert.equal(checkLinks(out).pages, 7);
  run('devto.mjs');
  const exported = fs.readFileSync(path.join(root, 'devto/part1-example.md'), 'utf8');
  assert.match(exported, /tags: clickhouse, kafka, database, dataengineering/);
  assert.match(exported, /https:\/\/maksim-gr.github.io\/posts\/example\/images\/chart.svg/);
  assert.equal(fs.readdirSync(path.join(root, 'devto')).length, 1);
  const originalImage = home.match(/src="([^"]+chart\.svg[^"]*)"/)[1];
  fs.writeFileSync(path.join(folder, 'images/chart.svg'), '<svg xmlns="http://www.w3.org/2000/svg"><title>Updated</title></svg>');
  run('build.mjs', '--drafts');
  const updatedImage = fs.readFileSync(path.join(out, 'index.html'), 'utf8').match(/src="([^"]+chart\.svg[^"]*)"/)[1];
  assert.notEqual(updatedImage, originalImage, 'changed SVG content must get a fresh image URL');
  assert.equal(checkLinks(out).pages, 8);
  assert.match(fs.readFileSync(path.join(out, 'posts/next/index.html'), 'utf8'), /Previous: <a href="\/posts\/example\//);
  assert.match(fs.readFileSync(path.join(out, 'posts/example/index.html'), 'utf8'), /Next in/);
  const builtHome = fs.readFileSync(path.join(out, 'index.html'), 'utf8');
  post(root, '2026-10-11-next', source('draft: true\nseries: Example\npart: invalid'));
  for (const script of ['build.mjs', 'devto.mjs']) {
    assert.throws(() => execFileSync(process.execPath, [path.join(isolatedSite, script)], { stdio: 'pipe' }));
  }
  assert.equal(fs.readFileSync(path.join(out, 'index.html'), 'utf8'), builtHome);
  assert.equal(fs.readFileSync(path.join(root, 'devto/part1-example.md'), 'utf8'), exported);
});

test('link checker catches missing files, fragments, duplicate IDs, and decodes HTML attributes', (t) => {
  const root = fixture(t);
  const page = path.join(root, 'index.html');
  fs.writeFileSync(page, '<h1 id="hello">Hello</h1><a href="/#hello">OK</a><a href="https://example.org/absent">External</a><img src="a&amp;b.svg">');
  fs.writeFileSync(path.join(root, 'a&b.svg'), '<svg/>');
  assert.equal(checkLinks(root).references, 2);
  fs.appendFileSync(page, '<a href="/missing/">Missing</a><a href="#absent">Fragment</a><p id="hello">Duplicate</p>');
  assert.throws(() => checkLinks(root), (error) => {
    assert.match(error.message, /missing file/);
    assert.match(error.message, /missing fragment/);
    assert.match(error.message, /duplicate id/);
    return true;
  });
});


test('series landing URLs reject empty slugs and distinct names with the same slug', (t) => {
  const root = fixture(t);
  post(root, '2026-10-10-first', source('series: "C++"\npart: 1'));
  post(root, '2026-10-11-second', source('series: "C#"\npart: 2\ndraft: true'));
  assert.throws(() => readPosts(path.join(root, 'posts')), /colliding series slug/);
  fs.writeFileSync(path.join(root, 'posts/2026-10-11-second/post.md'), source('series: "!!!"\npart: 2'));
  assert.throws(() => readPosts(path.join(root, 'posts')), /invalid or colliding series slug/);
});

test('numbered series folders retain their explicit public URL slug', (t) => {
  const root = fixture(t);
  post(root, 'kafka-01-producer-on-the-wire', source('slug: kafka-producer-on-the-wire\nseries: Kafka Under the Hood\npart: 1'));
  assert.equal(readPosts(path.join(root, 'posts'))[0].slug, 'kafka-producer-on-the-wire');
  post(root, 'kafka-02-wire-protocol', source('slug: kafka-producer-on-the-wire\nseries: Kafka Under the Hood\npart: 2'));
  assert.throws(() => readPosts(path.join(root, 'posts')), /duplicate post slug/);
  for (const slug of ['""', '42', '"../escape"']) {
    fs.writeFileSync(path.join(root, 'posts/kafka-02-wire-protocol/post.md'), source(`slug: ${slug}`));
    assert.throws(() => readPosts(path.join(root, 'posts')));
  }
});
