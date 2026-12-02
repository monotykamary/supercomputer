/**
 * Provider-agnostic animated SVGs for the README (light and dark).
 *
 * Run: `bun assets/build.ts` -> writes `assets/{hero,run,flow,laws,peers}-{light,dark}.svg`.
 *
 * Zero dependencies. Pure flat architectural surfaces (monochrome neutral scale + one accent),
 * pure CSS and SMIL animations (GitHub serves SVGs as images: no scripts), meaningful static
 * resting frames, and `prefers-reduced-motion: reduce` freezes motion cleanly.
 */
import {mkdirSync, writeFileSync} from 'node:fs'
import {dirname, join} from 'node:path'
import {fileURLToPath} from 'node:url'

const HERE = dirname(fileURLToPath(import.meta.url))

type Theme = {
  bg: string
  surface: string
  slot: string
  line: string
  line2: string
  muted: string
  text2: string
  ink: string
  accent: string
  accentSoft: string
}

const THEMES: Record<'light' | 'dark', Theme> = {
  light: {
    bg: '#fefefe',
    surface: '#f4f4f5',
    slot: '#e4e4e7',
    line: '#e2e2e5',
    line2: '#c4c4ca',
    muted: '#71717a',
    text2: '#46464c',
    ink: '#09090b',
    accent: '#263fa9',
    accentSoft: '#e8ecf8',
  },
  dark: {
    bg: '#060606',
    surface: '#141416',
    slot: '#242428',
    line: '#26262a',
    line2: '#46464e',
    muted: '#9a9aa4',
    text2: '#c8c8d0',
    ink: '#fefefe',
    accent: '#7189f0',
    accentSoft: '#101528',
  },
}

const DISPLAY = "'Funnel Display','Inter',-apple-system,BlinkMacSystemFont,'Segoe UI',Helvetica,Arial,sans-serif"
const TEXT = "'Inter',-apple-system,BlinkMacSystemFont,'Segoe UI',Helvetica,Arial,sans-serif"
const MONO = "'IBM Plex Mono',ui-monospace,'SFMono-Regular',Menlo,Consolas,'Liberation Mono',monospace"

const esc = (s: string) =>
  s.replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;').replaceAll('"', '&quot;')

function mulberry32(seed: number) {
  let a = seed >>> 0
  return () => {
    a |= 0
    a = (a + 0x6d2b79f5) | 0
    let t = Math.imul(a ^ (a >>> 15), 1 | a)
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}

function wrapSvg(w: number, h: number, t: Theme, opts: {label: string; css?: string; defs?: string; body: string}): string {
  const defs = opts.defs ? `\n<defs>${opts.defs}\n</defs>` : ''
  return `<svg xmlns="http://www.w3.org/2000/svg" width="${w}" height="${h}" viewBox="0 0 ${w} ${h}" role="img" aria-label="${esc(opts.label)}">${defs}
<style>
.d{font-family:${DISPLAY}}
.t{font-family:${TEXT}}
.m{font-family:${MONO};font-variant-numeric:tabular-nums}
.ink{fill:${t.ink}} .t2{fill:${t.text2}} .mu{fill:${t.muted}} .ac{fill:${t.accent}}
${opts.css ?? ''}
@media (prefers-reduced-motion: reduce){*{animation:none!important}.smil{display:none!important}}
</style>
<rect x="0.5" y="0.5" width="${w - 1}" height="${h - 1}" rx="14" fill="${t.bg}" stroke="${t.line}"/>
${opts.body}
</svg>
`
}

function packets(
  path: string,
  count: number,
  dur: number,
  color: string,
  opts: {r?: number; begin0?: number; opacity?: [string, string]} = {},
): string {
  const r = opts.r ?? 3.4
  const [vals, keys] = opts.opacity ?? ['0;1;1;0', '0;.06;.94;1']
  const out: string[] = []
  for (let i = 0; i < count; i++) {
    const b = (opts.begin0 ?? 0) - (i * dur) / count
    out.push(
      `<circle class="smil" r="${r}" fill="${color}" opacity="0"><animate attributeName="opacity" values="${vals}" keyTimes="${keys}" dur="${dur}s" begin="${b.toFixed(2)}s" repeatCount="indefinite"/><animateMotion path="${path}" dur="${dur}s" begin="${b.toFixed(2)}s" repeatCount="indefinite"/></circle>`,
    )
  }
  return out.join('')
}

// ============================================================================================================
// 1. HERO: 24-Blade Compute Rack (880 x 342)
// ============================================================================================================
function hero(t: Theme): string {
  const w = 880
  const h = 342
  const rnd = mulberry32(19)

  const cols = 12
  const rows = 2
  const cw = 58
  const ch = 42
  const gx = 9
  const gy = 12
  const rackW = cols * cw + (cols - 1) * gx // 795
  const x0 = Math.round((w - rackW) / 2) // 43
  const y0 = 218

  const booting = new Set(['3,1', '9,0'])
  const paused = new Set(['1,0', '10,1'])
  const empty = new Set(['0,1', '11,1'])
  // Two wide double-slot blades (representing heavy multi-vCPU jobs packed alongside normal jobs)
  const wideBlades = new Set(['5,0', '7,1'])

  const cards: string[] = []
  const css: string[] = [
    `@keyframes pulse{0%,100%{opacity:1}50%{opacity:.28}}`,
    `.pulse{animation:pulse 2.4s ease-in-out infinite}`,
    `@keyframes fill{0%{opacity:0}9%{opacity:1}58%{opacity:1}70%{opacity:0}100%{opacity:0}}`,
    `@keyframes fillDim{0%{opacity:1}28%{opacity:1}40%{opacity:0}76%{opacity:0}88%{opacity:1}100%{opacity:1}}`,
    `@keyframes bootStroke{0%,100%{stroke:${t.line}}50%{stroke:${t.accent}}}`,
    `@keyframes bootLed{0%,20%{opacity:0}45%,75%{opacity:.9}92%,100%{opacity:0}}`,
    `@keyframes warmPip{0%,100%{opacity:.22}50%{opacity:.85}}`,
    `.boot{animation:bootStroke 1.8s ease-in-out infinite}`,
    `.wp{animation:warmPip 3.4s ease-in-out infinite}`,
  ]

  // Subtle physical 2U rack mounting rails with screw holes at left & right of the blade bank
  const railLeft = x0 - 15
  const railRight = x0 + rackW + 15
  const rails: string[] = [
    `<line x1="${railLeft}" y1="${y0 + 2}" x2="${railLeft}" y2="${y0 + rows * ch + gy - 2}" stroke="${t.line}" stroke-width="1"/>`,
    `<line x1="${railRight}" y1="${y0 + 2}" x2="${railRight}" y2="${y0 + rows * ch + gy - 2}" stroke="${t.line}" stroke-width="1"/>`,
  ]
  for (let r = 0; r < rows; r++) {
    const cy = y0 + r * (ch + gy) + ch / 2
    rails.push(
      `<circle cx="${railLeft}" cy="${cy - 8}" r="1.6" fill="${t.bg}" stroke="${t.line2}" stroke-width="0.9"/>`,
      `<circle cx="${railLeft}" cy="${cy + 8}" r="1.6" fill="${t.bg}" stroke="${t.line2}" stroke-width="0.9"/>`,
      `<circle cx="${railRight}" cy="${cy - 8}" r="1.6" fill="${t.bg}" stroke="${t.line2}" stroke-width="0.9"/>`,
      `<circle cx="${railRight}" cy="${cy + 8}" r="1.6" fill="${t.bg}" stroke="${t.line2}" stroke-width="0.9"/>`,
    )
  }

  let idx = 0
  for (let r = 0; r < rows; r++) {
    for (let c = 0; c < cols; c++) {
      const key = `${c},${r}`
      const x = x0 + c * (cw + gx)
      const y = y0 + r * (ch + gy)

      if (empty.has(key)) {
        cards.push(
          `<rect x="${x + 0.5}" y="${y + 0.5}" width="${cw - 1}" height="${ch - 1}" rx="7" fill="none" stroke="${t.line2}" stroke-dasharray="3 4"/>`,
        )
        continue
      }

      if (paused.has(key)) {
        // Warm paused blade: quiet chassis, unlit slot tracks, gently breathing status pip
        cards.push(
          `<rect x="${x + 0.5}" y="${y + 0.5}" width="${cw - 1}" height="${ch - 1}" rx="7" fill="${t.surface}" stroke="${t.line}"/>`,
          `<circle class="wp" cx="${x + cw - 7}" cy="${y + 6.5}" r="1.6" fill="${t.accent}"/>`,
        )
        for (let s = 0; s < 4; s++) {
          const sx = x + 8 + s * 11
          cards.push(`<rect x="${sx}" y="${y + 11}" width="7" height="20" rx="2" fill="${t.slot}"/>`)
        }
        continue
      }

      if (booting.has(key)) {
        // Waking / resuming blade: breathing accent border + sequential left-to-right LED wake sweep
        cards.push(
          `<rect class="boot" x="${x + 0.5}" y="${y + 0.5}" width="${cw - 1}" height="${ch - 1}" rx="7" fill="${t.surface}" stroke="${t.accent}" stroke-width="1.2"/>`,
        )
        for (let s = 0; s < 4; s++) {
          const sx = x + 8 + s * 11
          const cls = `bl${idx++}`
          css.push(`.${cls}{animation:bootLed 2.4s ${(s * 0.18).toFixed(2)}s ease-in-out infinite}`)
          cards.push(
            `<rect x="${sx}" y="${y + 11}" width="7" height="20" rx="2" fill="${t.slot}"/>`,
            `<rect class="${cls}" x="${sx}" y="${y + 11}" width="7" height="20" rx="2" fill="${t.accent}" opacity="${s < 2 ? '0.65' : '0'}"/>`,
          )
        }
        continue
      }

      // Active compute blade
      cards.push(
        `<rect x="${x + 0.5}" y="${y + 0.5}" width="${cw - 1}" height="${ch - 1}" rx="7" fill="${t.surface}" stroke="${t.line}"/>`,
      )

      if (wideBlades.has(key)) {
        // One double-width bar (2 vCPU job) + two single bars -> subtly conveys vCPU/RAM packing
        const specs = [
          {sx: x + 8, sw: 18},
          {sx: x + 30, sw: 7},
          {sx: x + 41, sw: 7},
        ]
        for (const sp of specs) {
          const dur = (3.4 + rnd() * 4.6).toFixed(2)
          const delay = (-rnd() * 4.6).toFixed(2)
          const restingLit = rnd() > 0.25
          const cls = `s${idx++}`
          css.push(`.${cls}{animation:${restingLit ? 'fillDim' : 'fill'} ${dur}s ${delay}s infinite}`)
          cards.push(
            `<rect x="${sp.sx}" y="${y + 11}" width="${sp.sw}" height="20" rx="2" fill="${t.slot}"/>`,
            `<rect class="${cls}" x="${sp.sx}" y="${y + 11}" width="${sp.sw}" height="20" rx="2" fill="${t.accent}" opacity="${restingLit ? '1' : '0'}"/>`,
          )
        }
      } else {
        for (let s = 0; s < 4; s++) {
          const sx = x + 8 + s * 11
          const dur = (3.0 + rnd() * 5.2).toFixed(2)
          const delay = (-rnd() * 5.2).toFixed(2)
          const restingLit = rnd() > 0.28
          const cls = `s${idx++}`
          css.push(`.${cls}{animation:${restingLit ? 'fillDim' : 'fill'} ${dur}s ${delay}s infinite}`)
          cards.push(
            `<rect x="${sx}" y="${y + 11}" width="7" height="20" rx="2" fill="${t.slot}"/>`,
            `<rect class="${cls}" x="${sx}" y="${y + 11}" width="7" height="20" rx="2" fill="${t.accent}" opacity="${restingLit ? '1' : '0'}"/>`,
          )
        }
      }
    }
  }

  const body = `
<g>
  <circle class="pulse" cx="46" cy="45" r="4" fill="${t.accent}"/>
  <text class="m mu" x="58" y="49.5" font-size="12.5" letter-spacing=".02em">remote compute · warm pool · proven rules</text>
  <text class="d ink" x="40" y="114" font-size="58" font-weight="700" letter-spacing="-.03em">supercomputer</text>
  <text class="t t2" x="42" y="150" font-size="17.5">Run any repo's jobs on remote boxes, from a laptop that may close at any moment.</text>
  <text class="t t2" x="42" y="175" font-size="17.5">No controller. Warm pools that wake in seconds. Every decision proven.</text>
</g>
<text class="m mu" x="${x0}" y="${y0 - 12}" font-size="11" letter-spacing=".05em">THE POOL · PACKED BY vCPU &amp; MEMORY</text>
<text class="m mu" x="${x0 + rackW}" y="${y0 - 12}" font-size="11" text-anchor="end" letter-spacing=".03em">lit = running · dim = warm · dashed = open</text>
${rails.join('')}
${cards.join('')}
`

  return wrapSvg(w, h, t, {
    label: 'supercomputer: remote job runner with a warm pool of packed compute boxes and formally proven rules',
    css: css.join('\n'),
    body,
  })
}

// ============================================================================================================
// 2. FLOW: Clean 5-Card Architecture Flow with Mini Compute Rack (880 x 358)
// ============================================================================================================
function flow(t: Theme): string {
  const w = 880
  const h = 358
  const rnd = mulberry32(7)

  const box = (x: number, y: number, bw: number, bh: number, title: string, subs: string[], strong = false) => {
    const stroke = strong ? t.accent : t.line
    const sw = strong ? 1.5 : 1
    const fill = strong ? t.accentSoft : t.surface
    const parts = [
      `<rect x="${x + 0.5}" y="${y + 0.5}" width="${bw - 1}" height="${bh - 1}" rx="10" fill="${fill}" stroke="${stroke}" stroke-width="${sw}"/>`,
      `<text class="d ink" x="${x + 18}" y="${y + 29}" font-size="17" font-weight="600">${esc(title)}</text>`,
    ]
    for (let i = 0; i < subs.length; i++) {
      parts.push(`<text class="m mu" x="${x + 18}" y="${y + 50 + i * 17}" font-size="11.5">${esc(subs[i]!)}</text>`)
    }
    return parts.join('')
  }

  // Smooth non-crossing Bezier paths
  const pIn = 'M 176 176 L 234 176'
  const pRun = 'M 418 162 C 466 162 466 86 520 86'
  const pWarm = 'M 418 184 C 466 184 466 206 520 206'
  const pRetry = 'M 418 198 C 470 198 456 296 520 296'
  const pWake = 'M 654 170 L 654 140'
  const pPause = 'M 716 140 L 716 170'

  const css: string[] = [
    `@keyframes fill{0%{opacity:0}10%{opacity:1}60%{opacity:1}72%{opacity:0}100%{opacity:0}}`,
    `@keyframes fillDim{0%{opacity:1}32%{opacity:1}44%{opacity:0}78%{opacity:0}90%{opacity:1}100%{opacity:1}}`,
  ]

  // Miniature 8-blade rack nestled inside "Remote boxes"
  const chips: string[] = []
  let j = 0
  for (let i = 0; i < 8; i++) {
    const cx = 538 + i * 37.5
    chips.push(
      `<rect x="${cx}" y="102" width="30" height="22" rx="4.5" fill="${t.bg}" stroke="${t.line}"/>`,
    )
    for (let s = 0; s < 3; s++) {
      const sx = cx + 5 + s * 7.5
      const dur = (2.6 + rnd() * 3.8).toFixed(2)
      const del = (-rnd() * 3.8).toFixed(2)
      const lit = rnd() > 0.28
      const cls = `c${j++}`
      css.push(`.${cls}{animation:${lit ? 'fillDim' : 'fill'} ${dur}s ${del}s infinite}`)
      chips.push(
        `<rect x="${sx}" y="107.5" width="4.5" height="11" rx="1.2" fill="${t.slot}"/>`,
        `<rect class="${cls}" x="${sx}" y="107.5" width="4.5" height="11" rx="1.2" fill="${t.accent}" opacity="${lit ? '1' : '0'}"/>`,
      )
    }
  }

  const defs = `
  <marker id="fa" viewBox="0 0 8 8" refX="6.5" refY="4" markerWidth="5.5" markerHeight="5.5" orient="auto">
    <path d="M1 1.5 L6.5 4 L1 6.5" fill="none" stroke="${t.accent}" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/>
  </marker>
  <marker id="fm" viewBox="0 0 8 8" refX="6.5" refY="4" markerWidth="5.5" markerHeight="5.5" orient="auto">
    <path d="M1 1.5 L6.5 4 L1 6.5" fill="none" stroke="${t.line2}" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/>
  </marker>`

  const body = `
<path d="${pIn}" fill="none" stroke="${t.accent}" stroke-width="1.5"/>
<path d="${pRun}" fill="none" stroke="${t.accent}" stroke-width="1.5"/>
<path d="${pWarm}" fill="none" stroke="${t.line2}" stroke-width="1.4"/>
<path d="${pRetry}" fill="none" stroke="${t.line2}" stroke-width="1.4" stroke-dasharray="4 5"/>
<path d="${pWake}" fill="none" stroke="${t.accent}" stroke-width="1.3" marker-end="url(#fa)"/>
<path d="${pPause}" fill="none" stroke="${t.line2}" stroke-width="1.3" stroke-dasharray="3 3" marker-end="url(#fm)"/>
<text class="m mu" x="646" y="159" font-size="10" text-anchor="end">resume</text>
<text class="m mu" x="724" y="159" font-size="10">pause</text>

${box(32, 143, 144, 66, 'jobs.json', ['repo tree by hash'])}
${box(234, 122, 184, 108, 'batch rule', ['proven & compiled', 'gates every act', 'log → batch.json'])}
${box(520, 30, 328, 110, 'Remote boxes', ['detached (setsid) · packed by vCPU & RAM'], true)}
${chips.join('')}
${box(520, 170, 328, 70, 'Warm pool', ['paused on disk · wakes in secs · auto-reaps'])}
${box(520, 260, 328, 68, 'Lost box → retry', ['requeues lost work · nonzero exit is final'])}

<text class="m mu" x="242" y="259" font-size="11">Laptop closes mid-batch?</text>
<text class="m mu" x="242" y="276" font-size="11">batch fetch replays batch.json</text>

${packets(pIn, 3, 2.4, t.accent)}
${packets(pRun, 4, 2.2, t.accent)}
${packets(pWake, 1, 2.8, t.accent, {r: 2.8})}
${packets(pPause, 1, 3.8, t.muted, {r: 2.5, begin0: -1.4})}
${packets(pWarm, 1, 4.6, t.muted, {begin0: -1.0, opacity: ['0;1;1;0;0', '0;.06;.9;.95;1']})}
${packets(pRetry, 1, 8.6, t.muted, {begin0: -5.4, opacity: ['0;0;1;1;0', '0;.60;.65;.95;1']})}
`

  return wrapSvg(w, h, t, {
    label: 'jobs.json and the repo tree pass through the compiled batch rule to detached remote boxes backed by a warm pool; lost boxes retry and batch fetch resumes if your laptop closes',
    css: css.join('\n'),
    defs,
    body,
  })
}

// ============================================================================================================
// 3. TERMINAL RUN: Pure Swiss Terminal, Verbatim `src/run.ts` Output (880 x 284)
// ============================================================================================================
function terminal(t: Theme): string {
  const w = 880
  const cmd = 'supercomputer run --jobs jobs.json --out runs/x'
  const out: ['mu' | '' | 'ink' | 'ok', string][] = [
    ['mu', 'batch 20261202-190534-9oib2o: 3 jobs, 0 answered, 3 queued, 0 out; sc-repo-bced8733'],
    ['mu', 'box sc-pool-k9m2x4a1: resumed from the warm pool'],
    ['mu', 'box sc-pool-r4p8w1c7: creating 8 vCPU / 16 GiB'],
    ['', 'unit                                      exit   0      2 s'],
    ['', 'typecheck                                 exit   0      3 s'],
    ['', 'bench                                     exit   0      9 s   (4 outputs, sha256 ok)'],
    ['ok', 'batch 20261202-190534-9oib2o: passed: 3 passed, 0 failed, 0 lost; runs/x/summary.tsv'],
    ['mu', 'box sc-pool-k9m2x4a1: paused into the warm pool'],
  ]

  const lh = 22
  const top = 74
  const h = top + (out.length + 1) * lh + 26 // 298
  const period = 13.0
  const typeEnd = 2.4
  const n = cmd.length
  const cw = 8.4 // monospace 14px ≈ 0.6em
  const typePct = ((typeEnd / period) * 100).toFixed(1)

  const css: string[] = [
    `.cur{animation:blink 1s steps(1) infinite}`,
    `@keyframes blink{50%{opacity:0}}`,
    // Use scaleX on clipPath rect (transform-origin at x=46) so Chrome/Safari/Firefox animate cleanly,
    // while resting default is full width for static / reduced-motion!
    `@keyframes type{0%{transform:scaleX(0)}${typePct}%,96%{transform:scaleX(1)}100%{transform:scaleX(0)}}`,
    `.typed{transform-origin:46px 0;animation:type ${period}s steps(${n}) infinite}`,
    `@keyframes caret{0%{transform:translateX(-${Math.round(n * cw)}px)}${typePct}%,96%{transform:translateX(0)}100%{transform:translateX(-${Math.round(n * cw)}px)}}`,
    `.caret{animation:caret ${period}s steps(${n}) infinite}`,
  ]

  const rows: string[] = []
  for (let i = 0; i < out.length; i++) {
    const [style, text] = out[i]!
    const at = (((typeEnd + 0.45 + i * 0.55) / period) * 100).toFixed(1)
    const on = (Number(at) + 0.2).toFixed(1)
    css.push(
      `@keyframes l${i}{0%,${at}%{opacity:0}${on}%,95%{opacity:1}100%{opacity:0}}`,
      `.l${i}{animation:l${i} ${period}s infinite}`,
    )
    const cls = style === 'ok' ? 'ac' : style === 'mu' ? 'mu' : style === 'ink' ? 'ink' : 't2'
    rows.push(
      `<text class="m ${cls} l${i}" x="28" y="${top + (i + 1) * lh}" font-size="14" xml:space="preserve">${esc(text)}</text>`,
    )
  }

  const defs = `
  <clipPath id="term-clip"><rect class="typed" x="46" y="${top - 16}" width="${Math.round(n * cw + 8)}" height="22"/></clipPath>`

  const body = `
<rect x="0.5" y="0.5" width="${w - 1}" height="38" rx="14" fill="${t.surface}"/>
<rect x="0.5" y="24" width="${w - 1}" height="15" fill="${t.surface}"/>
<line x1="0" y1="38.5" x2="${w}" y2="38.5" stroke="${t.line}"/>
<circle cx="24" cy="19.5" r="5" fill="${t.line2}"/>
<circle cx="42" cy="19.5" r="5" fill="${t.line2}"/>
<circle cx="60" cy="19.5" r="5" fill="${t.line2}"/>
<text class="m mu" x="${w / 2}" y="24" font-size="12" text-anchor="middle">~/my-repo</text>
<text class="m ac" x="28" y="${top}" font-size="14">$</text>
<text class="m ink" x="46" y="${top}" font-size="14" clip-path="url(#term-clip)" xml:space="preserve">${esc(cmd)}</text>
<g class="caret"><rect class="cur" x="${Math.round(46 + n * cw + 3)}" y="${top - 13}" width="8" height="16" fill="${t.accent}" opacity=".85"/></g>
${rows.join('')}
`

  return wrapSvg(w, h, t, {
    label: `a terminal running: ${cmd}`,
    css: css.join('\n'),
    defs,
    body,
  })
}

// ============================================================================================================
// 4. LAWS: Minimal 3-Column Swiss Proof Strip (880 x 134)
// ============================================================================================================
function laws(t: Theme): string {
  const w = 880
  const h = 134
  const stats: [string, string][] = [
    ['39', 'laws proven from any state'],
    ['12', 'broken variants refuted'],
    ['0', 'assumptions · 5 compiled rules'],
  ]
  const note = "bun run laws · gdp-wired · proveSteps({from: 'any'})"
  const cell = (w - 40) / stats.length

  const css: string[] = [
    `@keyframes draw{0%,8%{stroke-dashoffset:24}30%,94%{stroke-dashoffset:0}100%{stroke-dashoffset:24}}`,
    `@keyframes ring{0%,8%{stroke-dashoffset:76}26%,94%{stroke-dashoffset:0}100%{stroke-dashoffset:76}}`,
  ]
  const parts: string[] = []
  for (let i = 0; i < stats.length; i++) {
    const [num, label] = stats[i]!
    const x = 20 + i * cell
    const d = (0.35 * i).toFixed(2)
    css.push(`.k${i}{animation:draw 6.4s ${d}s infinite} .r${i}{animation:ring 6.4s ${d}s infinite}`)
    if (i > 0) {
      parts.push(`<line x1="${Math.round(x)}" y1="28" x2="${Math.round(x)}" y2="${h - 32}" stroke="${t.line}"/>`)
    }
    const cx = Math.round(x + 36)
    const cy = 58
    parts.push(
      `<circle class="r${i}" cx="${cx}" cy="${cy}" r="12" fill="none" stroke="${t.accent}" stroke-width="1.6" stroke-dasharray="76" transform="rotate(-90 ${cx} ${cy})"/>`,
      `<path class="k${i}" d="M${(cx - 5.5).toFixed(1)} ${(cy + 0.5).toFixed(1)} l3.8 3.8 l7 -7.6" fill="none" stroke="${t.accent}" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" stroke-dasharray="24"/>`,
      `<text class="d ink" x="${Math.round(x + 60)}" y="68" font-size="34" font-weight="650" letter-spacing="-.02em">${esc(num)}</text>`,
      `<text class="t mu" x="${Math.round(x + 62)}" y="92" font-size="13">${esc(label)}</text>`,
    )
  }
  parts.push(
    `<text class="m mu" x="34" y="${h - 13}" font-size="10.5">the proven rule is what runs</text>`,
    `<text class="m mu" x="${w - 24}" y="${h - 13}" font-size="10.5" text-anchor="end">${esc(note)}</text>`,
  )

  return wrapSvg(w, h, t, {
    label: stats.map(([n, l]) => `${n} ${l}`).join(', '),
    css: css.join('\n'),
    body: parts.join(''),
  })
}

// ============================================================================================================
// 5. PEERS: Minimal Swiss Controller-less Peer Ledger (880 x 236)
// ============================================================================================================
function peers(t: Theme): string {
  const w = 880
  const h = 236
  const rnd = mulberry32(29)

  const pLaunch = 'M 184 114 L 242 114'
  const pCommit = 'M 612 92 L 552 92'
  const pReplay = 'M 552 138 L 612 138'

  const css: string[] = [
    `@keyframes lapDim{0%,26%{opacity:1}36%,76%{opacity:.38}86%,100%{opacity:1}}`,
    `@keyframes blk2{0%,28%{opacity:.35}38%,92%{opacity:1}100%{opacity:.35}}`,
    `@keyframes blk3{0%,56%{opacity:.35}66%,92%{opacity:1}100%{opacity:.35}}`,
    `@keyframes pfill{0%{opacity:0}12%{opacity:1}62%{opacity:1}74%{opacity:0}100%{opacity:0}}`,
    `@keyframes pboot{0%,100%{stroke:${t.line}}50%{stroke:${t.accent}}}`,
    `.lap{animation:lapDim 9s ease-in-out infinite}`,
    `.b2{animation:blk2 7.5s ease-in-out infinite}`,
    `.b3{animation:blk3 7.5s ease-in-out infinite}`,
    `.pboot{animation:pboot 2.2s ease-in-out infinite}`,
  ]

  // 4 minimalist commit blocks inside the central ledger
  const commits = [
    {id: 'c0', op: 'init', cls: ''},
    {id: 'c1', op: 'start', cls: ''},
    {id: 'c2', op: 'exit', cls: 'b2'},
    {id: 'c3', op: 'done', cls: 'b3'},
  ]
  const chain: string[] = []
  for (let i = 0; i < commits.length; i++) {
    const c = commits[i]!
    const bx = 262 + i * 70
    const by = 104
    if (i < commits.length - 1) {
      chain.push(`<line x1="${bx + 56}" y1="${by + 20}" x2="${bx + 70}" y2="${by + 20}" stroke="${t.line2}" stroke-width="1.2"/>`)
    }
    chain.push(
      `<g class="${c.cls}">`,
      `<rect x="${bx + 0.5}" y="${by + 0.5}" width="55" height="39" rx="6" fill="${t.bg}" stroke="${i === 3 ? t.accent : t.line}"/>`,
      `<text class="m ${i === 3 ? 'ac' : 'ink'}" x="${bx + 28}" y="${by + 17}" font-size="11" font-weight="600" text-anchor="middle">${c.id}</text>`,
      `<text class="m mu" x="${bx + 28}" y="${by + 31}" font-size="9.5" text-anchor="middle">${c.op}</text>`,
      `</g>`,
    )
  }

  // 3 mini rack peer blades on the right
  const peerRows: string[] = []
  let pi = 0
  const pSpecs = [
    {y: 86, label: 'runs & commits', mode: 'active' as const},
    {y: 122, label: 'idle → hands off', mode: 'handoff' as const},
    {y: 158, label: 'gone → retried', mode: 'gone' as const},
  ]
  for (const ps of pSpecs) {
    const bx = 630
    if (ps.mode === 'gone') {
      peerRows.push(
        `<rect x="${bx + 0.5}" y="${ps.y + 0.5}" width="44" height="23" rx="5" fill="none" stroke="${t.line2}" stroke-dasharray="3 3"/>`,
        `<text class="m mu" x="${bx + 56}" y="${ps.y + 15.5}" font-size="10.5">${esc(ps.label)}</text>`,
      )
    } else if (ps.mode === 'handoff') {
      peerRows.push(
        `<rect class="pboot" x="${bx + 0.5}" y="${ps.y + 0.5}" width="44" height="23" rx="5" fill="${t.bg}" stroke="${t.accent}"/>`,
        `<text class="m mu" x="${bx + 56}" y="${ps.y + 15.5}" font-size="10.5">${esc(ps.label)}</text>`,
      )
      for (let s = 0; s < 4; s++) {
        peerRows.push(`<rect x="${bx + 6 + s * 8.5}" y="${ps.y + 6.5}" width="5.5" height="11" rx="1.4" fill="${t.slot}"/>`)
      }
    } else {
      peerRows.push(
        `<rect x="${bx + 0.5}" y="${ps.y + 0.5}" width="44" height="23" rx="5" fill="${t.bg}" stroke="${t.line}"/>`,
        `<text class="m t2" x="${bx + 56}" y="${ps.y + 15.5}" font-size="10.5">${esc(ps.label)}</text>`,
      )
      for (let s = 0; s < 4; s++) {
        const dur = (2.6 + rnd() * 3.0).toFixed(2)
        const del = (-rnd() * 3.0).toFixed(2)
        const cls = `pf${pi++}`
        css.push(`.${cls}{animation:pfill ${dur}s ${del}s infinite}`)
        peerRows.push(
          `<rect x="${bx + 6 + s * 8.5}" y="${ps.y + 6.5}" width="5.5" height="11" rx="1.4" fill="${t.slot}"/>`,
          `<rect class="${cls}" x="${bx + 6 + s * 8.5}" y="${ps.y + 6.5}" width="5.5" height="11" rx="1.4" fill="${t.accent}" opacity="${s < 3 ? '1' : '0'}"/>`,
        )
      }
    }
  }

  const defs = `
  <marker id="pa" viewBox="0 0 8 8" refX="6.5" refY="4" markerWidth="5.5" markerHeight="5.5" orient="auto">
    <path d="M1 1.5 L6.5 4 L1 6.5" fill="none" stroke="${t.accent}" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/>
  </marker>
  <marker id="pm" viewBox="0 0 8 8" refX="6.5" refY="4" markerWidth="5.5" markerHeight="5.5" orient="auto">
    <path d="M1 1.5 L6.5 4 L1 6.5" fill="none" stroke="${t.line2}" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/>
  </marker>`

  const body = `
<path d="${pLaunch}" fill="none" stroke="${t.accent}" stroke-width="1.4" marker-end="url(#pa)"/>
<path d="${pCommit}" fill="none" stroke="${t.accent}" stroke-width="1.4" marker-end="url(#pa)"/>
<path d="${pReplay}" fill="none" stroke="${t.line2}" stroke-width="1.4" stroke-dasharray="3 4" marker-end="url(#pm)"/>
<text class="m mu" x="582" y="84" font-size="9.5" text-anchor="middle">append</text>
<text class="m mu" x="582" y="153" font-size="9.5" text-anchor="middle">replay</text>

<!-- Left: launch -->
<g class="lap">
  <rect x="32.5" y="72.5" width="151" height="84" rx="10" fill="${t.surface}" stroke="${t.line}"/>
  <text class="d ink" x="48" y="100" font-size="16.5" font-weight="600">launch</text>
  <text class="m mu" x="48" y="121" font-size="11">your laptop</text>
  <text class="m mu" x="48" y="138" font-size="11">may close after</text>
</g>

<!-- Center: Append-only CAS ledger (focal accent card) -->
<rect x="242.5" y="34.5" width="309" height="160" rx="10" fill="${t.accentSoft}" stroke="${t.accent}" stroke-width="1.5"/>
<text class="d ink" x="262" y="63" font-size="17" font-weight="600">Append-only ledger</text>
<text class="m mu" x="262" y="83" font-size="11">expectedHeadOid · one append wins</text>
${chain.join('')}
<text class="m mu" x="262" y="172" font-size="10.5">stale append replays &amp; retries cleanly</text>

<!-- Right: Peer boxes -->
<rect x="612.5" y="34.5" width="235" height="160" rx="10" fill="${t.surface}" stroke="${t.line}"/>
<text class="d ink" x="630" y="63" font-size="17" font-weight="600">Peer boxes</text>
${peerRows.join('')}

${packets(pLaunch, 1, 4.5, t.accent, {r: 3.1, opacity: ['0;1;1;0;0', '0;.05;.30;.36;1']})}
${packets(pCommit, 2, 2.6, t.accent, {r: 3.0})}
${packets(pReplay, 2, 3.2, t.muted, {r: 2.8, begin0: -0.9})}

<text class="m mu" x="34" y="${h - 14}" font-size="10.5">every peer runs the same proven rule · decideIdle guards the last box</text>
<text class="m mu" x="${w - 32}" y="${h - 14}" font-size="10.5" text-anchor="end">supercomputer launch · batch fetch</text>
`

  return wrapSvg(w, h, t, {
    label: 'Controller-less peers: laptop launches and may disconnect while autonomous peer boxes coordinate through an append-only CAS ledger',
    css: css.join('\n'),
    defs,
    body,
  })
}

// ============================================================================================================
// Build all light & dark SVGs
// ============================================================================================================
const OUT = process.argv[2] ?? HERE
mkdirSync(OUT, {recursive: true})

const builders: [string, (t: Theme) => string][] = [
  ['hero', hero],
  ['flow', flow],
  ['run', terminal],
  ['laws', laws],
  ['peers', peers],
]

const written: string[] = []
for (const [name, fn] of builders) {
  for (const [mode, theme] of Object.entries(THEMES)) {
    const file = `${name}-${mode}.svg`
    writeFileSync(join(OUT, file), fn(theme), 'utf8')
    written.push(file)
  }
}

console.log(`wrote ${written.length} SVGs: ${written.join(', ')}`)
