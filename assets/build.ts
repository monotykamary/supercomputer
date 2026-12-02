/**
 * Provider-agnostic animated SVGs for the README (light and dark).
 *
 * Run: `bun assets/build.ts` -> writes `assets/{hero,run,flow,laws,peers}-{light,dark}.svg`.
 *
 * Zero external dependencies. Every animation uses pure CSS or SMIL (GitHub serves SVGs as images,
 * so scripts are stripped), resting attributes show a complete legible frame, and
 * `prefers-reduced-motion: reduce` pauses all motion cleanly.
 */
import {mkdirSync, writeFileSync} from 'node:fs'
import {dirname, join} from 'node:path'
import {fileURLToPath} from 'node:url'

const HERE = dirname(fileURLToPath(import.meta.url))

type Theme = {
  name: 'light' | 'dark'
  bg0: string
  bg1: string
  dot: string
  dotOp: string
  surface: string
  surface2: string
  line: string
  line2: string
  ink: string
  text2: string
  muted: string
  subtle: string
  accent: string
  accentCore: string
  accentSoft: string
  accentMid: string
  ok: string
  okSoft: string
  okMid: string
  warn: string
  warnSoft: string
  warnMid: string
  err: string
  errSoft: string
  errMid: string
  violet: string
  violetSoft: string
  violetMid: string
  glowOp: string
}

const THEMES: Record<'light' | 'dark', Theme> = {
  light: {
    name: 'light',
    bg0: '#ffffff',
    bg1: '#f7f9fc',
    dot: '#cbd5e1',
    dotOp: '0.55',
    surface: '#ffffff',
    surface2: '#f3f6fb',
    line: '#dde4ef',
    line2: '#c2cddf',
    ink: '#0b1220',
    text2: '#334155',
    muted: '#64748b',
    subtle: '#94a3b8',
    accent: '#2563eb',
    accentCore: '#1d4ed8',
    accentSoft: '#eff5ff',
    accentMid: '#bfdbfe',
    ok: '#059669',
    okSoft: '#ecfdf5',
    okMid: '#a7f3d0',
    warn: '#d97706',
    warnSoft: '#fffbeb',
    warnMid: '#fde68a',
    err: '#dc2626',
    errSoft: '#fef2f2',
    errMid: '#fecaca',
    violet: '#7c3aed',
    violetSoft: '#f5f3ff',
    violetMid: '#ddd6fe',
    glowOp: '0.10',
  },
  dark: {
    name: 'dark',
    bg0: '#0f1623',
    bg1: '#090d14',
    dot: '#1e2b3e',
    dotOp: '0.70',
    surface: '#111827',
    surface2: '#0d131f',
    line: '#1e2a3d',
    line2: '#32435d',
    ink: '#f8fafc',
    text2: '#cbd5e1',
    muted: '#8295b0',
    subtle: '#536580',
    accent: '#60a5fa',
    accentCore: '#3b82f6',
    accentSoft: '#111f38',
    accentMid: '#1e3a6e',
    ok: '#34d399',
    okSoft: '#0b241d',
    okMid: '#14533e',
    warn: '#fbbf24',
    warnSoft: '#241b0b',
    warnMid: '#523b12',
    err: '#f87171',
    errSoft: '#281318',
    errMid: '#5e212a',
    violet: '#a78bfa',
    violetSoft: '#1b1530',
    violetMid: '#3b2c66',
    glowOp: '0.18',
  },
}

const DISPLAY = "-apple-system,BlinkMacSystemFont,'SF Pro Display','Inter','Segoe UI',Helvetica,Arial,sans-serif"
const TEXT = "-apple-system,BlinkMacSystemFont,'SF Pro Text','Inter','Segoe UI',Helvetica,Arial,sans-serif"
const MONO = "ui-monospace,'SFMono-Regular','SF Mono',Menlo,Consolas,'Liberation Mono',monospace"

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

function wrapSvg(
  w: number,
  h: number,
  t: Theme,
  opts: {
    id: string
    label: string
    css?: string
    defs?: string
    body: string
    aura?: {cx: number; cy: number; r: number; color?: string}
    grid?: boolean
  },
): string {
  const {id, label, css = '', defs = '', body, aura, grid = true} = opts
  const bgId = `${id}-bg`
  const patId = `${id}-dots`
  const auraId = `${id}-aura`
  const glowId = `${id}-glow`
  const glowSmId = `${id}-glow-sm`
  const auraColor = aura?.color ?? t.accentCore

  return `<svg xmlns="http://www.w3.org/2000/svg" width="${w}" height="${h}" viewBox="0 0 ${w} ${h}" role="img" aria-label="${esc(label)}">
<defs>
  <linearGradient id="${bgId}" x1="0" y1="0" x2="0" y2="1">
    <stop offset="0%" stop-color="${t.bg0}"/>
    <stop offset="100%" stop-color="${t.bg1}"/>
  </linearGradient>
  ${
    grid
      ? `<pattern id="${patId}" width="20" height="20" patternUnits="userSpaceOnUse">
    <circle cx="10" cy="10" r="0.9" fill="${t.dot}" opacity="${t.dotOp}"/>
  </pattern>`
      : ''
  }
  ${
    aura
      ? `<radialGradient id="${auraId}" cx="${((aura.cx / w) * 100).toFixed(1)}%" cy="${((aura.cy / h) * 100).toFixed(1)}%" r="${((aura.r / w) * 100).toFixed(1)}%">
    <stop offset="0%" stop-color="${auraColor}" stop-opacity="${t.glowOp}"/>
    <stop offset="100%" stop-color="${auraColor}" stop-opacity="0"/>
  </radialGradient>`
      : ''
  }
  <filter id="${glowId}" x="-50%" y="-50%" width="200%" height="200%">
    <feGaussianBlur stdDeviation="2.6" result="b"/>
    <feMerge><feMergeNode in="b"/><feMergeNode in="SourceGraphic"/></feMerge>
  </filter>
  <filter id="${glowSmId}" x="-40%" y="-40%" width="180%" height="180%">
    <feGaussianBlur stdDeviation="1.5" result="b"/>
    <feMerge><feMergeNode in="b"/><feMergeNode in="SourceGraphic"/></feMerge>
  </filter>
  <clipPath id="${id}-frame"><rect x="0.5" y="0.5" width="${w - 1}" height="${h - 1}" rx="16"/></clipPath>
  ${defs}
</defs>
<style>
.d{font-family:${DISPLAY}}
.t{font-family:${TEXT}}
.m{font-family:${MONO};font-variant-numeric:tabular-nums}
.ink{fill:${t.ink}} .t2{fill:${t.text2}} .mu{fill:${t.muted}} .su{fill:${t.subtle}}
.ac{fill:${t.accent}} .ok{fill:${t.ok}} .wn{fill:${t.warn}} .er{fill:${t.err}} .vi{fill:${t.violet}}
${css}
@media (prefers-reduced-motion: reduce){
  *{animation:none!important;transition:none!important}
  .smil-only{display:none!important}
}
</style>
<g clip-path="url(#${id}-frame)">
  <rect x="0" y="0" width="${w}" height="${h}" fill="url(#${bgId})"/>
  ${grid ? `<rect x="0" y="0" width="${w}" height="${h}" fill="url(#${patId})"/>` : ''}
  ${aura ? `<rect x="0" y="0" width="${w}" height="${h}" fill="url(#${auraId})"/>` : ''}
  ${body}
</g>
<rect x="0.5" y="0.5" width="${w - 1}" height="${h - 1}" rx="16" fill="none" stroke="${t.line}"/>
</svg>
`
}

function pill(
  x: number,
  y: number,
  w: number,
  h: number,
  text: string,
  opts: {fill: string; stroke: string; textFill: string; dotFill?: string; cls?: string; dotCls?: string; fontSize?: number},
): string {
  const fs = opts.fontSize ?? 10
  const cy = y + h / 2
  const textW = text.length * fs * 0.62
  const dotGap = opts.dotFill ? 11 : 0
  const contentW = textW + dotGap
  const startX = x + (w - contentW) / 2
  const dot = opts.dotFill
    ? `<circle class="${opts.dotCls ?? ''}" cx="${(startX + 3).toFixed(1)}" cy="${cy}" r="2.8" fill="${opts.dotFill}"/>`
    : ''
  const tx = opts.dotFill ? startX + 11 : x + w / 2
  const anchor = opts.dotFill ? 'start' : 'middle'
  return `<g class="${opts.cls ?? ''}">
  <rect x="${x + 0.5}" y="${y + 0.5}" width="${w - 1}" height="${h - 1}" rx="${h / 2}" fill="${opts.fill}" stroke="${opts.stroke}"/>
  ${dot}
  <text class="m" x="${tx.toFixed(1)}" y="${(cy + fs * 0.34).toFixed(1)}" font-size="${fs}" font-weight="500" fill="${opts.textFill}" text-anchor="${anchor}" letter-spacing=".04em">${esc(text)}</text>
</g>`
}

function smilPackets(
  path: string,
  count: number,
  dur: number,
  color: string,
  opts: {r?: number; beginOffset?: number; glowId?: string; opacity?: string; keyTimes?: string} = {},
): string {
  const r = opts.r ?? 3.4
  const filter = opts.glowId ? ` filter="url(#${opts.glowId})"` : ''
  const out: string[] = []
  for (let i = 0; i < count; i++) {
    const begin = (opts.beginOffset ?? 0) - (i * dur) / count
    const op = opts.opacity
      ? `<animate attributeName="opacity" values="${opts.opacity}"${opts.keyTimes ? ` keyTimes="${opts.keyTimes}"` : ''} dur="${dur}s" begin="${begin.toFixed(2)}s" repeatCount="indefinite"/>`
      : ''
    out.push(
      `<circle class="smil-only" r="${r}" fill="${color}"${filter}>${op}<animateMotion path="${path}" dur="${dur}s" begin="${begin.toFixed(2)}s" repeatCount="indefinite" calcMode="linear"/></circle>`,
    )
  }
  return out.join('\n')
}

// ============================================================================================================
// 1. HERO: Fleet Telemetry Banner (900 x 392)
// ============================================================================================================
function hero(t: Theme): string {
  const w = 900
  const h = 392
  const rnd = mulberry32(42)
  const css: string[] = [
    `@keyframes beacon{0%,100%{opacity:1}50%{opacity:.35}}`,
    `@keyframes sonar{0%{transform:scale(1);opacity:.7}70%{transform:scale(2.8);opacity:0}100%{transform:scale(2.8);opacity:0}}`,
    `@keyframes slotPulse{0%,100%{opacity:.95}55%{opacity:.95}64%{opacity:.18}76%{opacity:.18}84%{opacity:.95}}`,
    `@keyframes resumeStroke{0%,30%{stroke:${t.warnMid}}45%,82%{stroke:${t.accent}}95%,100%{stroke:${t.warnMid}}}`,
    `@keyframes resumeDot{0%,30%{fill:${t.warn}}45%,82%{fill:${t.accent}}95%,100%{fill:${t.warn}}}`,
    `@keyframes resumeBars{0%,36%{opacity:.18}48%,80%{opacity:.95}92%,100%{opacity:.18}}`,
    `@keyframes resumeWarmLbl{0%,34%{opacity:1}42%,86%{opacity:0}94%,100%{opacity:1}}`,
    `@keyframes resumeLiveLbl{0%,38%{opacity:0}46%,82%{opacity:1}90%,100%{opacity:0}}`,
    `@keyframes warmBreathe{0%,100%{opacity:.45}50%{opacity:1}}`,
    `@keyframes finishSlot{0%,68%{fill:${t.accent}}76%,92%{fill:${t.ok}}100%{fill:${t.accent}}}`,
    `.beacon{animation:beacon 2.4s ease-in-out infinite}`,
    `.sonar{transform-origin:44px 40px;animation:sonar 2.4s cubic-bezier(.16,1,.3,1) infinite}`,
    `.warm-dot{animation:warmBreathe 3.2s ease-in-out infinite}`,
    `.res-box{animation:resumeStroke 7.5s ease-in-out infinite}`,
    `.res-dot{animation:resumeDot 7.5s ease-in-out infinite}`,
    `.res-bars{animation:resumeBars 7.5s ease-in-out infinite}`,
    `.res-wlbl{animation:resumeWarmLbl 7.5s ease-in-out infinite}`,
    `.res-llbl{animation:resumeLiveLbl 7.5s ease-in-out infinite}`,
    `.fin-bar{animation:finishSlot 5.6s ease-in-out infinite}`,
  ]

  type BoxSpec = {
    id: string
    spec: string
    kind: 'active' | 'gpu' | 'timing' | 'resuming' | 'warm' | 'reaped' | 'finishing'
    lanes?: {segs: number[]}[]
  }

  const boxes: BoxSpec[] = [
    {id: 'box-01', spec: '8c · 16g', kind: 'active', lanes: [{segs: [0.34, 0.28, 0.24]}, {segs: [0.46, 0.36]}]},
    {id: 'box-02', spec: '8c · 16g', kind: 'active', lanes: [{segs: [0.22, 0.26, 0.22, 0.18]}, {segs: [0.30, 0.38, 0.20]}]},
    {id: 'box-03', spec: '16c · 32g', kind: 'active', lanes: [{segs: [0.52, 0.36]}, {segs: [0.40, 0.44]}]},
    {id: 'box-04', spec: 'GPU · A100', kind: 'gpu', lanes: [{segs: [0.88]}, {segs: [0.74]}]},
    {id: 'box-05', spec: '8c · 16g', kind: 'resuming', lanes: [{segs: [0.42, 0.34]}, {segs: [0.56, 0.24]}]},
    {id: 'box-06', spec: '4c · 8g', kind: 'active', lanes: [{segs: [0.44, 0.38]}, {segs: [0.34, 0.46]}]},
    {id: 'box-07', spec: 'TIMING · 1×', kind: 'timing', lanes: [{segs: [0.92]}, {segs: [0.64]}]},
    {id: 'box-08', spec: '8c · 16g', kind: 'finishing', lanes: [{segs: [0.32, 0.54]}, {segs: [0.48, 0.34]}]},
    {id: 'box-09', spec: '8c · 16g', kind: 'warm'},
    {id: 'box-10', spec: 'SLOT · CAP', kind: 'reaped'},
  ]

  const cols = 5
  const bw = 152
  const bh = 60
  const gx = 10
  const gy = 10
  const x0 = 50
  const y0 = 222

  const cards: string[] = []
  let segIdx = 0

  for (let i = 0; i < boxes.length; i++) {
    const b = boxes[i]!
    const col = i % cols
    const row = Math.floor(i / cols)
    const x = x0 + col * (bw + gx)
    const y = y0 + row * (bh + gy)

    if (b.kind === 'reaped') {
      cards.push(`<g>
  <rect x="${x + 0.5}" y="${y + 0.5}" width="${bw - 1}" height="${bh - 1}" rx="9" fill="none" stroke="${t.line2}" stroke-dasharray="4 4"/>
  <text class="m su" x="${x + 11}" y="${y + 18}" font-size="10">${b.id}</text>
  <text class="m su" x="${x + bw - 11}" y="${y + 18}" font-size="9.2" text-anchor="end">${b.spec}</text>
  <text class="m su" x="${x + bw / 2}" y="${y + 42}" font-size="9.2" text-anchor="middle" letter-spacing=".04em">AUTO-REAP · 30m</text>
</g>`)
      continue
    }

    if (b.kind === 'warm') {
      cards.push(`<g>
  <rect x="${x + 0.5}" y="${y + 0.5}" width="${bw - 1}" height="${bh - 1}" rx="9" fill="${t.warnSoft}" stroke="${t.warnMid}"/>
  <circle class="warm-dot" cx="${x + 13}" cy="${y + 14.5}" r="3" fill="${t.warn}"/>
  <text class="m ink" x="${x + 22}" y="${y + 18}" font-size="10" font-weight="500">${b.id}</text>
  <text class="m wn" x="${x + bw - 10}" y="${y + 18}" font-size="9.2" text-anchor="end">${b.spec}</text>
  <rect x="${x + 10}" y="${y + 29}" width="${bw - 20}" height="19" rx="5" fill="${t.surface}" stroke="${t.warnMid}" stroke-opacity="0.7"/>
  <text class="m wn" x="${x + bw / 2}" y="${y + 42}" font-size="9" text-anchor="middle" letter-spacing=".04em">PAUSED · DISK ONLY</text>
</g>`)
      continue
    }

    const isViolet = b.kind === 'gpu' || b.kind === 'timing'
    const isResuming = b.kind === 'resuming'
    const stroke = isViolet ? t.violetMid : isResuming ? t.warnMid : t.line
    const fill = isViolet ? t.violetSoft : t.surface
    const dotColor = isViolet ? t.violet : isResuming ? t.warn : t.ok
    const barColor = isViolet ? t.violet : t.accent

    const parts: string[] = [
      `<rect${isResuming ? ' class="res-box"' : ''} x="${x + 0.5}" y="${y + 0.5}" width="${bw - 1}" height="${bh - 1}" rx="9" fill="${fill}" stroke="${stroke}"${isResuming ? ' stroke-width="1.2"' : ''}/>`,
      `<circle${isResuming ? ' class="res-dot"' : ''} cx="${x + 13}" cy="${y + 14.5}" r="3" fill="${dotColor}"/>`,
      `<text class="m ink" x="${x + 22}" y="${y + 18}" font-size="10" font-weight="500">${b.id}</text>`,
    ]

    if (isResuming) {
      // Resting state shows RESUMING cleanly (LIVE starts at opacity="0" so static renders never overlap)
      parts.push(
        `<text class="m wn res-wlbl" x="${x + bw - 10}" y="${y + 18}" font-size="8.8" text-anchor="end" letter-spacing=".03em">RESUMING</text>`,
        `<text class="m ac res-llbl" x="${x + bw - 10}" y="${y + 18}" font-size="8.8" text-anchor="end" letter-spacing=".03em" opacity="0">LIVE · 2s</text>`,
      )
    } else {
      parts.push(
        `<text class="m ${isViolet ? 'vi' : 'mu'}" x="${x + bw - 10}" y="${y + 18}" font-size="9" text-anchor="end">${b.spec}</text>`,
      )
    }

    const trackX = x + 32
    const trackW = bw - 42
    const laneLabels = b.kind === 'gpu' ? ['GPU', 'MEM'] : ['CPU', 'MEM']
    const lanes = b.lanes ?? []

    for (let li = 0; li < lanes.length; li++) {
      const ly = y + 29 + li * 13
      parts.push(
        `<text class="m su" x="${x + 10}" y="${ly + 7.5}" font-size="7.8" letter-spacing=".03em">${laneLabels[li]}</text>`,
        `<rect x="${trackX}" y="${ly}" width="${trackW}" height="8" rx="2.5" fill="${t.surface2}"/>`,
      )
      let cursor = trackX + 1
      const segs = lanes[li]!.segs
      for (let si = 0; si < segs.length; si++) {
        const frac = segs[si]!
        const sw = Math.max(8, Math.round((trackW - (segs.length + 1) * 2) * frac))
        const dur = (3.4 + rnd() * 4.4).toFixed(2)
        const delay = (-rnd() * 4.4).toFixed(2)
        if (isResuming) {
          parts.push(
            `<rect class="res-bars" x="${cursor}" y="${ly + 1}" width="${sw}" height="6" rx="2" fill="${barColor}"/>`,
          )
        } else if (b.kind === 'finishing' && li === 0 && si === 1) {
          parts.push(
            `<rect class="fin-bar" x="${cursor}" y="${ly + 1}" width="${sw}" height="6" rx="2" fill="${t.accent}"/>`,
          )
        } else if (isViolet) {
          parts.push(
            `<rect x="${cursor}" y="${ly + 1}" width="${sw}" height="6" rx="2" fill="${barColor}" opacity="0.9"/>`,
          )
        } else {
          const cls = `hs${segIdx++}`
          css.push(`.${cls}{animation:slotPulse ${dur}s ${delay}s ease-in-out infinite}`)
          parts.push(
            `<rect class="${cls}" x="${cursor}" y="${ly + 1}" width="${sw}" height="6" rx="2" fill="${barColor}"/>`,
          )
        }
        cursor += sw + 3
      }
    }

    cards.push(`<g>\n${parts.join('\n')}\n</g>`)
  }

  const busOut = 'M 426 201 L 666 201'
  const busIn = 'M 666 208 L 426 208'

  const body = `
<!-- Top Eyebrow & Badges -->
<g>
  <circle class="sonar" cx="44" cy="40" r="4" fill="none" stroke="${t.accent}" stroke-width="1.2" opacity="0"/>
  <circle class="beacon" cx="44" cy="40" r="4" fill="${t.accent}"/>
  <text class="m mu" x="58" y="44" font-size="11.5" font-weight="500" letter-spacing=".08em">REMOTE COMPUTE · WARM POOL · FORMALLY PROVEN</text>
  ${pill(634, 28, 114, 24, 'NO CONTROLLER', {fill: t.surface, stroke: t.line, textFill: t.muted, fontSize: 9.8})}
  ${pill(756, 28, 108, 24, 'LAPTOP-SAFE', {fill: t.okSoft, stroke: t.okMid, textFill: t.ok, dotFill: t.ok, fontSize: 9.8})}
</g>

<!-- Display Wordmark & Subtitle -->
<g>
  <text class="d ink" x="38" y="106" font-size="54" font-weight="700" letter-spacing="-.03em">supercomputer</text>
  <text class="t t2" x="40" y="138" font-size="16.5">Run any repo's jobs on remote boxes — from a laptop that may close at any moment.</text>
  <text class="t mu" x="40" y="161" font-size="15">Bin-packed vCPUs &amp; memory, warm-pool resumes, detached runs, and proven rules that execute.</text>
</g>

<!-- Right Summary Telemetry Chip -->
<g>
  <rect x="668" y="68" width="196" height="44" rx="10" fill="${t.surface}" stroke="${t.line}"/>
  <text class="m su" x="682" y="85" font-size="9.5" letter-spacing=".06em">RULE ENGINE</text>
  <text class="m ok" x="850" y="85" font-size="9.5" text-anchor="end" font-weight="600">39 LAWS ✓</text>
  <text class="m ink" x="682" y="102" font-size="11.5" font-weight="500">8 active · 1 warm</text>
  <circle cx="847" cy="98" r="3" fill="${t.accent}"/>
</g>

<!-- Fleet Container -->
<rect x="36" y="184" width="828" height="190" rx="12" fill="${t.surface2}" stroke="${t.line}"/>
<text class="m mu" x="52" y="207" font-size="10.5" font-weight="600" letter-spacing=".07em">REMOTE FLEET · BIN-PACKED BY vCPU &amp; MEMORY</text>

<!-- Dispatch / Fetch Micro Bus -->
<circle cx="426" cy="201" r="2" fill="${t.accent}" opacity="0.65"/>
<circle cx="666" cy="201" r="2" fill="${t.accent}" opacity="0.65"/>
<line x1="426" y1="201" x2="666" y2="201" stroke="${t.line2}" stroke-width="1"/>
<circle cx="426" cy="208" r="2" fill="${t.ok}" opacity="0.65"/>
<circle cx="666" cy="208" r="2" fill="${t.ok}" opacity="0.65"/>
<line x1="426" y1="208" x2="666" y2="208" stroke="${t.line2}" stroke-width="1" stroke-dasharray="3 3"/>
${smilPackets(busOut, 2, 3.0, t.accent, {r: 2.6, glowId: 'hero-glow-sm'})}
${smilPackets(busIn, 2, 3.4, t.ok, {r: 2.6, beginOffset: -1.1, glowId: 'hero-glow-sm'})}
<text class="m su" x="850" y="207" font-size="10" text-anchor="end" letter-spacing=".05em">DETACHED · sha256 ✓</text>

<!-- Fleet Cards -->
${cards.join('\n')}

<!-- Bottom Legend -->
<g font-size="10" class="m mu">
  <circle cx="56" cy="360" r="3.2" fill="${t.accent}"/><text x="65" y="363.5">active packing</text>
  <circle cx="176" cy="360" r="3.2" fill="${t.violet}"/><text x="185" y="363.5">GPU / --timing</text>
  <circle cx="298" cy="360" r="3.2" fill="${t.warn}"/><text x="307" y="363.5">warm pool (paused)</text>
  <circle cx="446" cy="360" r="3.2" fill="none" stroke="${t.line2}" stroke-dasharray="2 2"/><text x="455" y="363.5">auto-reaped slot</text>
  <text class="su" x="848" y="363.5" text-anchor="end">every act gated by the compiled rule</text>
</g>
`

  return wrapSvg(w, h, t, {
    id: 'hero',
    label: 'supercomputer: provider-agnostic remote compute orchestrator with a warm pool, bin-packed vCPUs and memory, and formally proven rules',
    css: css.join('\n'),
    body,
    aura: {cx: 450, cy: 250, r: 420},
  })
}

// ============================================================================================================
// 2. FLOW / ARCHITECTURE: No Controller, Proven Rule Gate, Detached Boxes (900 x 424)
// ============================================================================================================
function flow(t: Theme): string {
  const w = 900
  const h = 424
  const rnd = mulberry32(11)
  const css: string[] = [
    `@keyframes gatePulse{0%,100%{opacity:1}50%{opacity:.45}}`,
    `@keyframes barAct{0%,100%{opacity:.95}60%{opacity:.95}70%{opacity:.22}82%{opacity:.22}90%{opacity:.95}}`,
    `@keyframes warmWake{0%,45%{stroke:${t.warnMid};fill:${t.surface}}58%,86%{stroke:${t.accent};fill:${t.accentSoft}}96%,100%{stroke:${t.warnMid};fill:${t.surface}}}`,
    `@keyframes sleepPulse{0%,100%{opacity:.55}50%{opacity:1}}`,
    `.gate-dot{animation:gatePulse 2.2s ease-in-out infinite}`,
    `.warm-wake{animation:warmWake 6.5s ease-in-out infinite}`,
    `.sleep-dot{animation:sleepPulse 3.0s ease-in-out infinite}`,
  ]

  // Columns: Left (28..232, w=204) | Center (326..624, w=298) | Right (664..872, w=208)
  const pTreeToRule = 'M 130 150 L 130 178'
  const pRuleToBoxes = 'M 232 206 C 280 206 280 122 326 122'
  const pBoxesToOut = 'M 326 184 C 280 184 280 344 232 344'
  const pResume = 'M 438 256 L 438 224'
  const pPause = 'M 514 224 L 514 256'
  const pDetached = 'M 624 106 L 664 106'
  const pLostOut = 'M 624 176 C 644 176 644 202 664 202'
  const pRetryBack = 'M 664 232 C 644 232 644 202 624 202'
  const pTransport = 'M 624 338 L 664 338'

  // Live boxes inside "Active Remote Boxes" (x: 326, y: 58, w: 298, h: 166)
  const miniBoxes: string[] = []
  const mSpecs = [
    {name: 'box-a', tag: '8c · 16g', bars: [48, 36, 26], color: t.accent},
    {name: 'box-b', tag: '8c · 16g', bars: [34, 44, 30], color: t.accent},
    {name: 'box-c', tag: 'GPU · 1 job', bars: [108], color: t.violet},
  ]
  for (let i = 0; i < mSpecs.length; i++) {
    const m = mSpecs[i]!
    const bx = 342
    const by = 110 + i * 35
    const bw = 266
    const bh = 28
    const segs: string[] = []
    let cx = bx + 130
    for (let j = 0; j < m.bars.length; j++) {
      const sw = m.bars[j]!
      const cls = `fb${i}_${j}`
      const dur = (3.0 + rnd() * 3.5).toFixed(2)
      const del = (-rnd() * 3.5).toFixed(2)
      css.push(`.${cls}{animation:barAct ${dur}s ${del}s ease-in-out infinite}`)
      segs.push(`<rect class="${cls}" x="${cx}" y="${by + 9}" width="${sw}" height="10" rx="2.5" fill="${m.color}"/>`)
      cx += sw + 5
    }
    miniBoxes.push(`<g>
  <rect x="${bx}" y="${by}" width="${bw}" height="${bh}" rx="6" fill="${t.surface}" stroke="${t.line}"/>
  <circle cx="${bx + 12}" cy="${by + 14}" r="2.8" fill="${t.ok}"/>
  <text class="m ink" x="${bx + 21}" y="${by + 17.5}" font-size="10" font-weight="500">${m.name}</text>
  <text class="m su" x="${bx + 62}" y="${by + 17.5}" font-size="9">${m.tag}</text>
  <rect x="${bx + 128}" y="${by + 7}" width="128" height="14" rx="3.5" fill="${t.surface2}"/>
  ${segs.join('')}
</g>`)
  }

  // Warm pool chips inside "Warm Pool & Reaper" (x: 326, y: 256, w: 298, h: 138)
  const warmChips = [0, 1, 2].map((i) => {
    const cx = 342 + i * 91
    const cy = 308
    const wake = i === 0
    return `<g>
  <rect${wake ? ' class="warm-wake"' : ''} x="${cx}" y="${cy}" width="84" height="32" rx="6" fill="${t.surface}" stroke="${t.warnMid}"/>
  <circle cx="${cx + 12}" cy="${cy + 16}" r="2.6" fill="${wake ? t.accent : t.warn}"/>
  <text class="m ${wake ? 'ac' : 'wn'}" x="${cx + 21}" y="${cy + 19.5}" font-size="9.5" font-weight="500">${wake ? 'waking' : 'paused'}</text>
</g>`
  })

  const defs = `
  <marker id="arr-ac" viewBox="0 0 8 8" refX="6.5" refY="4" markerWidth="6" markerHeight="6" orient="auto">
    <path d="M1 1.5 L6.5 4 L1 6.5" fill="none" stroke="${t.accent}" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/>
  </marker>
  <marker id="arr-ok" viewBox="0 0 8 8" refX="6.5" refY="4" markerWidth="6" markerHeight="6" orient="auto">
    <path d="M1 1.5 L6.5 4 L1 6.5" fill="none" stroke="${t.ok}" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/>
  </marker>
  <marker id="arr-wn" viewBox="0 0 8 8" refX="6.5" refY="4" markerWidth="6" markerHeight="6" orient="auto">
    <path d="M1 1.5 L6.5 4 L1 6.5" fill="none" stroke="${t.warn}" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/>
  </marker>
  <marker id="arr-mu" viewBox="0 0 8 8" refX="6.5" refY="4" markerWidth="6" markerHeight="6" orient="auto">
    <path d="M1 1.5 L6.5 4 L1 6.5" fill="none" stroke="${t.line2}" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/>
  </marker>`

  const body = `
<!-- Top Header -->
<text class="m mu" x="28" y="34" font-size="10.5" font-weight="600" letter-spacing=".07em">ARCHITECTURE · NO CONTROLLER · DETACHED EXECUTION</text>
<text class="m su" x="872" y="34" font-size="10" text-anchor="end" letter-spacing=".05em">ZERO PROVIDER LOCK-IN</text>

<!-- Conduits -->
<path d="${pTreeToRule}" fill="none" stroke="${t.accent}" stroke-width="1.5" marker-end="url(#arr-ac)"/>
<path d="${pRuleToBoxes}" fill="none" stroke="${t.accent}" stroke-width="1.6" marker-end="url(#arr-ac)"/>
<path d="${pBoxesToOut}" fill="none" stroke="${t.ok}" stroke-width="1.6" marker-end="url(#arr-ok)"/>
<path d="${pResume}" fill="none" stroke="${t.warn}" stroke-width="1.5" marker-end="url(#arr-wn)"/>
<path d="${pPause}" fill="none" stroke="${t.line2}" stroke-width="1.4" stroke-dasharray="3 3" marker-end="url(#arr-mu)"/>
<path d="${pDetached}" fill="none" stroke="${t.line2}" stroke-width="1.4" stroke-dasharray="3 3"/>
<path d="${pLostOut}" fill="none" stroke="${t.errMid}" stroke-width="1.4" stroke-dasharray="3 3"/>
<path d="${pRetryBack}" fill="none" stroke="${t.accent}" stroke-width="1.4" marker-end="url(#arr-ac)"/>
<path d="${pTransport}" fill="none" stroke="${t.line2}" stroke-width="1.4" stroke-dasharray="3 3"/>

<!-- Conduit Labels -->
<rect x="239" y="138" width="80" height="18" rx="4" fill="${t.bg0}" opacity="0.94"/>
<text class="m ac" x="279" y="150.5" font-size="9" text-anchor="middle" font-weight="500">setsid launch</text>

<rect x="239" y="262" width="80" height="18" rx="4" fill="${t.bg0}" opacity="0.94"/>
<text class="m ok" x="279" y="274.5" font-size="9" text-anchor="middle" font-weight="500">sha256 fetch</text>

<text class="m wn" x="430" y="244" font-size="9.2" text-anchor="end">resume</text>
<text class="m mu" x="522" y="244" font-size="9.2">pause</text>

<!-- COLUMN 1: Client (Ephemeral) -->
<g>
  <rect x="28.5" y="58.5" width="203" height="91" rx="11" fill="${t.surface}" stroke="${t.line}"/>
  <text class="d ink" x="44" y="83" font-size="15" font-weight="600">repo + jobs.json</text>
  <text class="m mu" x="44" y="105" font-size="10">git tree → sha256 tarball</text>
  <text class="m mu" x="44" y="122" font-size="10">pushed once per box</text>
  <text class="m su" x="44" y="138" font-size="9.5">named images · build caches</text>
</g>

<g>
  <rect x="28.5" y="178.5" width="203" height="108" rx="11" fill="${t.accentSoft}" stroke="${t.accent}" stroke-width="1.5"/>
  <circle class="gate-dot" cx="216" cy="196" r="3.4" fill="${t.accent}"/>
  <text class="d ink" x="44" y="203" font-size="15" font-weight="650">Proven Batch Rule</text>
  <text class="m t2" x="44" y="225" font-size="10">compiled state machine</text>
  <text class="m t2" x="44" y="242" font-size="10">gates every op before I/O</text>
  <rect x="44" y="255" width="172" height="20" rx="5" fill="${t.surface}" stroke="${t.accentMid}"/>
  <text class="m ac" x="130" y="268.5" font-size="9.2" text-anchor="middle" font-weight="500">accepted log → batch.json</text>
</g>

<g>
  <rect x="28.5" y="312.5" width="203" height="82" rx="11" fill="${t.okSoft}" stroke="${t.okMid}" stroke-width="1.3"/>
  <text class="d ink" x="44" y="337" font-size="14.5" font-weight="600">Verified Results</text>
  <text class="m ok" x="217" y="337" font-size="9.5" text-anchor="end" font-weight="600">✓ sha256</text>
  <text class="m t2" x="44" y="358" font-size="10">&lt;out&gt;/summary.tsv</text>
  <text class="m mu" x="44" y="375" font-size="10">&lt;name&gt;.log · &lt;name&gt;.files/</text>
</g>

<!-- COLUMN 2: Remote Compute Fleet -->
<g>
  <rect x="326.5" y="58.5" width="297" height="165" rx="12" fill="${t.surface2}" stroke="${t.accent}" stroke-width="1.4"/>
  <text class="d ink" x="342" y="82" font-size="14.8" font-weight="650">Active Remote Boxes</text>
  ${pill(550, 68, 58, 18, 'setsid', {fill: t.accentSoft, stroke: t.accentMid, textFill: t.accent, fontSize: 8.8})}
  <text class="m mu" x="342" y="99" font-size="9.5">packed by vCPU &amp; RAM · outputs stay on box</text>
  ${miniBoxes.join('\n')}
</g>

<g>
  <rect x="326.5" y="256.5" width="297" height="138" rx="12" fill="${t.surface2}" stroke="${t.line}"/>
  <text class="d ink" x="342" y="280" font-size="14.8" font-weight="600">Warm Pool &amp; Reaper</text>
  <text class="m wn" x="608" y="280" font-size="9" text-anchor="end" font-weight="600" letter-spacing=".04em">DISK ONLY</text>
  <text class="m mu" x="342" y="297" font-size="9.5">resumes in seconds before creating a fresh box</text>
  ${warmChips.join('\n')}
  <text class="m su" x="342" y="360" font-size="9.3">auto-reap past keep (30m) · hold-keep (6h)</text>
  <text class="m su" x="342" y="376" font-size="9.3">24h server backstop · box lifetime guard</text>
</g>

<!-- COLUMN 3: Resilience & Durability -->
<g>
  <rect x="664.5" y="58.5" width="207" height="98" rx="11" fill="${t.surface}" stroke="${t.line}"/>
  <circle class="sleep-dot" cx="856" cy="76" r="3" fill="${t.warn}"/>
  <text class="d ink" x="680" y="82" font-size="14.5" font-weight="600">Laptop Closes?</text>
  <text class="m mu" x="680" y="103" font-size="9.5">jobs keep running on boxes</text>
  <text class="m mu" x="680" y="119" font-size="9.5">boxes pause when idle</text>
  <text class="m ac" x="680" y="138" font-size="9.5" font-weight="500">batch fetch &lt;out&gt; resumes</text>
</g>

<g>
  <rect x="664.5" y="174.5" width="207" height="100" rx="11" fill="${t.surface}" stroke="${t.line}"/>
  <text class="d ink" x="680" y="198" font-size="14.5" font-weight="600">Lost Box → Retry</text>
  <text class="m mu" x="680" y="219" font-size="9.5">lost attempt requeues safely</text>
  <text class="m mu" x="680" y="235" font-size="9.5">nonzero exit = data (no retry)</text>
  <text class="m su" x="680" y="254" font-size="9.3">--strict-once: at most 1 try</text>
</g>

<g>
  <rect x="664.5" y="292.5" width="207" height="102" rx="11" fill="${t.surface}" stroke="${t.line}"/>
  <text class="d ink" x="680" y="316" font-size="14.5" font-weight="600">Transport Resilience</text>
  <text class="m mu" x="680" y="337" font-size="9.5">rate limits &amp; 5xx waited out</text>
  <text class="m mu" x="680" y="353" font-size="9.5">idempotent create &amp; launch</text>
  <text class="m ok" x="680" y="372" font-size="9.5" font-weight="500">never costs a job attempt</text>
</g>

<!-- Animated SMIL Data Packets -->
${smilPackets(pTreeToRule, 1, 2.2, t.accent, {r: 3.1, glowId: 'flow-glow-sm'})}
${smilPackets(pRuleToBoxes, 3, 2.8, t.accent, {r: 3.4, glowId: 'flow-glow'})}
${smilPackets(pBoxesToOut, 3, 3.2, t.ok, {r: 3.4, beginOffset: -0.9, glowId: 'flow-glow'})}
${smilPackets(pResume, 1, 3.2, t.warn, {r: 3.0, glowId: 'flow-glow-sm'})}
${smilPackets(pPause, 1, 4.4, t.muted, {r: 2.6, beginOffset: -1.8})}
${smilPackets(pLostOut, 1, 6.4, t.err, {r: 3.0, beginOffset: -2.0, opacity: '0;1;1;0;0', keyTimes: '0;.12;.45;.55;1'})}
${smilPackets(pRetryBack, 1, 6.4, t.accent, {r: 3.0, beginOffset: -2.0, opacity: '0;0;1;1;0', keyTimes: '0;.48;.58;.92;1', glowId: 'flow-glow-sm'})}
`

  return wrapSvg(w, h, t, {
    id: 'flow',
    label: 'How a batch runs: repo tree and jobs go through the proven batch rule to detached remote boxes backed by a warm pool, returning sha256-verified results even if your laptop closes',
    css: css.join('\n'),
    defs,
    body,
    aura: {cx: 475, cy: 145, r: 360},
  })
}

// ============================================================================================================
// 3. TERMINAL RUN: Authentic `src/run.ts` Output + Synced Progress Bar (900 x 376)
// ============================================================================================================
function terminal(t: Theme): string {
  const w = 900
  const cmd = 'supercomputer run --jobs jobs.json --out runs/x'
  const lines: {style: 'mu' | 'am' | 't2' | 'ink' | 'ok'; text: string; bold?: boolean}[] = [
    {style: 'mu', text: 'batch 20261202-190534-9oib2o: 3 jobs, 0 answered, 3 queued, 0 out; sc-repo-bced8733'},
    {style: 'am', text: 'box sc-pool-k9m2x4a1: resumed from the warm pool'},
    {style: 'mu', text: 'box sc-pool-r4p8w1c7: creating 8 vCPU / 16 GiB'},
    {style: 't2', text: 'unit: started on sc-pool-k9m2x4a1'},
    {style: 't2', text: 'typecheck: started on sc-pool-k9m2x4a1'},
    {style: 't2', text: 'bench: started on sc-pool-r4p8w1c7'},
    {style: 'ink', text: 'unit: exit 0 in 2 s'},
    {style: 'ink', text: 'typecheck: exit 0 in 3 s'},
    {style: 'ink', text: 'bench: exit 0 in 9 s, 4 output files'},
    {style: 'am', text: 'box sc-pool-k9m2x4a1: paused into the warm pool'},
    {style: 'ok', text: 'batch 20261202-190534-9oib2o: passed: 3 passed, 0 failed, 0 lost; runs/x/summary.tsv', bold: true},
  ]

  const top = 66
  const lh = 20.5
  const nextPromptY = top + (lines.length + 1) * lh + 2
  const footerY = nextPromptY + 18
  const h = Math.round(footerY + 42)
  const period = 14.0
  const typeEnd = 2.0

  const css: string[] = [
    `@keyframes blink{0%,49%{opacity:1}50%,100%{opacity:0}}`,
    `.cur{animation:blink 1s steps(1) infinite}`,
    `@keyframes typeReveal{0%{transform:scaleX(0)}${((typeEnd / period) * 100).toFixed(1)}%,96%{transform:scaleX(1)}99%,100%{transform:scaleX(0)}}`,
    `.typed-rect{transform-origin:42px 0;animation:typeReveal ${period}s steps(${cmd.length}) infinite}`,
  ]

  const lineTimes = [2.4, 2.9, 3.4, 4.0, 4.35, 4.9, 5.8, 6.4, 7.5, 8.2, 8.9]
  const clsMap = {mu: 'mu', am: 'wn', t2: 't2', ink: 'ink', ok: 'ok'} as const

  const rows: string[] = []
  for (let i = 0; i < lines.length; i++) {
    const l = lines[i]!
    const t0 = lineTimes[i]!
    const p0 = ((t0 / period) * 100).toFixed(1)
    const p1 = (((t0 + 0.25) / period) * 100).toFixed(1)
    css.push(
      `@keyframes ln${i}{0%,${p0}%{opacity:0;transform:translateY(3px)}${p1}%,95%{opacity:1;transform:translateY(0)}98%,100%{opacity:0}}`,
      `.ln${i}{animation:ln${i} ${period}s ease-out infinite}`,
    )
    const fw = l.bold ? ' font-weight="600"' : ''
    rows.push(
      `<text class="m ${clsMap[l.style]} ln${i}" x="26" y="${(top + (i + 1) * lh).toFixed(1)}" font-size="13"${fw} xml:space="preserve">${esc(l.text)}</text>`,
    )
  }

  const pDonePrompt = ((9.3 / period) * 100).toFixed(1)
  const pStart = ((3.8 / period) * 100).toFixed(1)
  const p1 = ((5.8 / period) * 100).toFixed(1)
  const p2 = ((6.4 / period) * 100).toFixed(1)
  const p3 = ((7.5 / period) * 100).toFixed(1)
  const pPass = ((8.9 / period) * 100).toFixed(1)
  css.push(
    `@keyframes donePrompt{0%,${pDonePrompt}%{opacity:0}${(Number(pDonePrompt) + 1.5).toFixed(1)}%,95%{opacity:1}98%,100%{opacity:0}}`,
    `.done-prompt{animation:donePrompt ${period}s ease-out infinite}`,
    `@keyframes prog{0%,${pStart}%{transform:scaleX(.04);fill:${t.accent}}${p1}%{transform:scaleX(.34);fill:${t.accent}}${p2}%{transform:scaleX(.67);fill:${t.accent}}${p3}%{transform:scaleX(1);fill:${t.ok}}95%{transform:scaleX(1);fill:${t.ok}}98%,100%{transform:scaleX(.04);fill:${t.accent}}}`,
    `.prog-fill{transform-origin:26px 0;animation:prog ${period}s ease-out infinite}`,
    `@keyframes passBadge{0%,${pPass}%{opacity:.25}${(Number(pPass) + 2).toFixed(1)}%,95%{opacity:1}98%,100%{opacity:.25}}`,
    `.pass-badge{animation:passBadge ${period}s ease-out infinite}`,
  )

  const defs = `
  <clipPath id="term-typed">
    <rect class="typed-rect" x="42" y="${top - 16}" width="520" height="24"/>
  </clipPath>`

  const body = `
<!-- Terminal Chrome -->
<rect x="0.5" y="0.5" width="${w - 1}" height="38" fill="${t.surface2}"/>
<line x1="0" y1="38.5" x2="${w}" y2="38.5" stroke="${t.line}"/>
<circle cx="24" cy="19.5" r="5" fill="${t.line2}"/>
<circle cx="42" cy="19.5" r="5" fill="${t.line2}"/>
<circle cx="60" cy="19.5" r="5" fill="${t.line2}"/>
<text class="m mu" x="${w / 2}" y="23.5" font-size="11.5" text-anchor="middle">~/my-repo — supercomputer run</text>
${pill(790, 9, 86, 20, 'DETACHED', {fill: t.okSoft, stroke: t.okMid, textFill: t.ok, dotFill: t.ok, fontSize: 9.2})}

<!-- Typed Command -->
<text class="m ac" x="26" y="${top}" font-size="13.5" font-weight="600">$</text>
<text class="m ink" x="42" y="${top}" font-size="13.5" font-weight="500" clip-path="url(#term-typed)" xml:space="preserve">${esc(cmd)}</text>

<!-- Output Lines -->
${rows.join('\n')}

<!-- Ready Prompt after completion -->
<g class="done-prompt">
  <text class="m ac" x="26" y="${nextPromptY.toFixed(1)}" font-size="13.5" font-weight="600">$</text>
  <rect class="cur" x="42" y="${(nextPromptY - 12).toFixed(1)}" width="7.5" height="14" rx="1.5" fill="${t.accent}" opacity="0.85"/>
</g>

<!-- Footer Status & Synced Progress Bar -->
<line x1="0" y1="${footerY.toFixed(1)}" x2="${w}" y2="${footerY.toFixed(1)}" stroke="${t.line}"/>
<rect x="0" y="${(footerY + 0.5).toFixed(1)}" width="${w}" height="${h - footerY}" fill="${t.surface2}"/>
<rect x="26" y="${(footerY + 18).toFixed(1)}" width="196" height="6" rx="3" fill="${t.line}"/>
<rect class="prog-fill" x="26" y="${(footerY + 18).toFixed(1)}" width="196" height="6" rx="3" fill="${t.ok}"/>
<text class="m mu" x="238" y="${(footerY + 25).toFixed(1)}" font-size="11">3/3 jobs · 1 warm resume · 4 outputs sha256 ✓</text>
${pill(748, footerY + 9, 128, 24, 'EXIT 0 · PASSED', {fill: t.okSoft, stroke: t.okMid, textFill: t.ok, dotFill: t.ok, cls: 'pass-badge', fontSize: 9.8})}
`

  return wrapSvg(w, h, t, {
    id: 'run',
    label: `Animated terminal running ${cmd}: 1 box resumed from warm pool, 1 created, 3 jobs passed with sha256-verified outputs`,
    css: css.join('\n'),
    defs,
    body,
    grid: false,
  })
}

// ============================================================================================================
// 4. LAWS: Formal Verification Strip + Proven vs Refuted Matrix (900 x 308)
// ============================================================================================================
function laws(t: Theme): string {
  const w = 900
  const h = 308

  const css: string[] = [
    `@keyframes ringDraw{0%,6%{stroke-dashoffset:88}28%,92%{stroke-dashoffset:0}100%{stroke-dashoffset:88}}`,
    `@keyframes markDraw{0%,12%{stroke-dashoffset:28}34%,92%{stroke-dashoffset:0}100%{stroke-dashoffset:28}}`,
    `@keyframes rowPulse{0%,100%{opacity:1}50%{opacity:.68}}`,
  ]

  const stats: {num: string; title: string; sub: string; color: string; soft: string; mid: string; icon: 'check' | 'x' | 'code' | 'zero'}[] = [
    {num: '39', title: 'laws proven', sub: '4 modules · 5 rules', color: t.ok, soft: t.okSoft, mid: t.okMid, icon: 'check'},
    {num: '12', title: 'bugs refuted', sub: 'each by a concrete run', color: t.err, soft: t.errSoft, mid: t.errMid, icon: 'x'},
    {num: '5', title: 'compiled rules', sub: 'the rule is what runs', color: t.accent, soft: t.accentSoft, mid: t.accentMid, icon: 'code'},
    {num: '0', title: 'assumptions', sub: 'checked from any state', color: t.ok, soft: t.okSoft, mid: t.okMid, icon: 'zero'},
  ]

  const statCards: string[] = []
  const cardW = 202
  const cardGap = 12
  const startX = 28

  for (let i = 0; i < stats.length; i++) {
    const s = stats[i]!
    const x = startX + i * (cardW + cardGap)
    const y = 46
    const cx = x + 30
    const cy = y + 41
    const delay = (i * 0.35).toFixed(2)
    css.push(
      `.lr${i}{animation:ringDraw 7s ${delay}s ease-in-out infinite}`,
      `.lm${i}{animation:markDraw 7s ${delay}s ease-in-out infinite}`,
    )

    let glyph = ''
    if (s.icon === 'check' || s.icon === 'zero') {
      glyph = `<path class="lm${i}" d="M${cx - 5.5} ${cy + 0.5} l3.8 3.8 l7.2 -7.8" fill="none" stroke="${s.color}" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" stroke-dasharray="28"/>`
    } else if (s.icon === 'x') {
      glyph = `<path class="lm${i}" d="M${cx - 4.8} ${cy - 4.8} L${cx + 4.8} ${cy + 4.8} M${cx + 4.8} ${cy - 4.8} L${cx - 4.8} ${cy + 4.8}" fill="none" stroke="${s.color}" stroke-width="2" stroke-linecap="round" stroke-dasharray="28"/>`
    } else {
      glyph = `<path class="lm${i}" d="M${cx - 2.5} ${cy - 4.5} L${cx - 6.5} ${cy} L${cx - 2.5} ${cy + 4.5} M${cx + 2.5} ${cy - 4.5} L${cx + 6.5} ${cy} L${cx + 2.5} ${cy + 4.5}" fill="none" stroke="${s.color}" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" stroke-dasharray="28"/>`
    }

    statCards.push(`<g>
  <rect x="${x + 0.5}" y="${y + 0.5}" width="${cardW - 1}" height="82" rx="11" fill="${t.surface}" stroke="${t.line}"/>
  <circle cx="${cx}" cy="${cy}" r="14" fill="${s.soft}"/>
  <circle class="lr${i}" cx="${cx}" cy="${cy}" r="14" fill="none" stroke="${s.color}" stroke-width="1.7" stroke-dasharray="88" transform="rotate(-90 ${cx} ${cy})"/>
  ${glyph}
  <text class="d ink" x="${x + 54}" y="${y + 39}" font-size="28" font-weight="700" letter-spacing="-.02em">${s.num}</text>
  <text class="t ink" x="${x + 54}" y="${y + 56}" font-size="12" font-weight="600">${esc(s.title)}</text>
  <text class="m su" x="${x + 54}" y="${y + 71}" font-size="9">${esc(s.sub)}</text>
</g>`)
  }

  const provenRows: [string, string][] = [
    ['live ≤ cap', 'live boxes stay within --max-boxes'],
    ['cpu ∧ mem fit', 'no box runs past its vCPUs or RAM'],
    ['closed ⇒ empty', 'no unfetched outputs ever lost'],
    ['done ⇒ final', 'an answer is never taken back'],
  ]

  const refutedRows: [string, string][] = [
    ['opens past the cap', 'src/batch.ts'],
    ['packs by vCPUs alone', 'src/batch.ts'],
    ['closes box with outputs', 'src/batch.ts'],
    ['deletes live batch box', 'src/pool.ts'],
  ]

  const leftRows = provenRows
    .map(([expr, desc], i) => {
      const ry = 186 + i * 22
      css.push(`.pr${i}{animation:rowPulse 5.6s ${(i * 0.45).toFixed(2)}s ease-in-out infinite}`)
      return `<g class="pr${i}">
  <circle cx="46" cy="${ry - 3.5}" r="6.5" fill="${t.okSoft}" stroke="${t.okMid}"/>
  <path d="M43 ${ry - 3.5} l2 2 l4 -4.2" fill="none" stroke="${t.ok}" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/>
  <text class="m ok" x="60" y="${ry}" font-size="10.5" font-weight="600">${esc(expr)}</text>
  <text class="t mu" x="172" y="${ry}" font-size="11">${esc(desc)}</text>
</g>`
    })
    .join('\n')

  const rightRows = refutedRows
    .map(([bug, src], i) => {
      const ry = 186 + i * 22
      css.push(`.rr${i}{animation:rowPulse 5.6s ${(i * 0.45 + 0.2).toFixed(2)}s ease-in-out infinite}`)
      return `<g class="rr${i}">
  <circle cx="474" cy="${ry - 3.5}" r="6.5" fill="${t.errSoft}" stroke="${t.errMid}"/>
  <path d="M471.5 ${ry - 6} l5 5 M476.5 ${ry - 6} l-5 5" fill="none" stroke="${t.err}" stroke-width="1.4" stroke-linecap="round"/>
  <text class="m ink" x="488" y="${ry}" font-size="10.5">${esc(bug)}</text>
  <text class="m su" x="752" y="${ry}" font-size="9.5" text-anchor="end">${esc(src)}</text>
  <rect x="766" y="${ry - 11.5}" width="88" height="16" rx="4" fill="${t.errSoft}" stroke="${t.errMid}"/>
  <text class="m er" x="810" y="${ry - 0.3}" font-size="8.8" font-weight="600" text-anchor="middle" letter-spacing=".05em">REFUTED</text>
</g>`
    })
    .join('\n')

  const body = `
<!-- Top Eyebrow -->
<text class="m mu" x="28" y="30" font-size="10.5" font-weight="600" letter-spacing=".07em">FORMAL VERIFICATION · PROVEN RULES THAT EXECUTE</text>
<text class="m ok" x="872" y="30" font-size="10" text-anchor="end" font-weight="600" letter-spacing=".04em">proveSteps({from: 'any'}) · ~3 s</text>

<!-- Headline Metrics Strip -->
${statCards.join('\n')}

<!-- Split Verification Matrix -->
<rect x="28.5" y="142.5" width="415" height="130" rx="11" fill="${t.surface}" stroke="${t.line}"/>
<text class="m mu" x="44" y="163" font-size="9.8" font-weight="600" letter-spacing=".07em">PROVEN INVARIANTS · HOLD FROM ANY STATE</text>
<line x1="29" y1="170.5" x2="443" y2="170.5" stroke="${t.line}"/>
${leftRows}

<rect x="456.5" y="142.5" width="415" height="130" rx="11" fill="${t.surface}" stroke="${t.line}"/>
<text class="m mu" x="472" y="163" font-size="9.8" font-weight="600" letter-spacing=".07em">BROKEN VARIANTS · REFUTED BY CONCRETE TRACE</text>
<line x1="457" y1="170.5" x2="871" y2="170.5" stroke="${t.line}"/>
${rightRows}

<!-- Footer Strip -->
<text class="m su" x="28" y="294" font-size="10">crossCheck verified · no second copy of decisions · batch.json replays through the same compiled machine</text>
<text class="m mu" x="872" y="294" font-size="10" text-anchor="end">bun run laws · gdp-wired</text>
`

  return wrapSvg(w, h, t, {
    id: 'laws',
    label: '39 laws proven from any valid state with 0 assumptions, 12 broken variants refuted by concrete runs, across 5 compiled rule modules',
    css: css.join('\n'),
    body,
    aura: {cx: 220, cy: 100, r: 340, color: t.ok},
  })
}

// ============================================================================================================
// 5. PEERS: Controller-less Peer Mesh + Append-Only CAS Ledger (900 x 284)
// ============================================================================================================
function peers(t: Theme): string {
  const w = 900
  const h = 284

  const css: string[] = [
    `@keyframes laptopSleep{0%,22%{opacity:1}32%,74%{opacity:.38}84%,100%{opacity:1}}`,
    `@keyframes sleepTag{0%,24%{opacity:0}34%,72%{opacity:1}82%,100%{opacity:0}}`,
    `@keyframes onlineTag{0%,24%{opacity:1}34%,72%{opacity:0}82%,100%{opacity:1}}`,
    `@keyframes commitPop2{0%,28%{opacity:.35}38%,95%{opacity:1}100%{opacity:.35}}`,
    `@keyframes commitPop3{0%,56%{opacity:.35}66%,95%{opacity:1}100%{opacity:.35}}`,
    `@keyframes casWin{0%,30%{opacity:.4}40%,78%{opacity:1}88%,100%{opacity:.4}}`,
    `@keyframes casRetry{0%,34%{opacity:.35}44%,62%{opacity:1}74%,100%{opacity:.35}}`,
    `.lap-body{animation:laptopSleep 10s ease-in-out infinite}`,
    `.lap-sleep{animation:sleepTag 10s ease-in-out infinite}`,
    `.lap-on{animation:onlineTag 10s ease-in-out infinite}`,
    `.c2-blk{animation:commitPop2 8s ease-in-out infinite}`,
    `.c3-blk{animation:commitPop3 8s ease-in-out infinite}`,
    `.cas-win{animation:casWin 8s ease-in-out infinite}`,
    `.cas-retry{animation:casRetry 8s ease-in-out infinite}`,
  ]

  // Columns: Left (28..218, w=190) | Center (258..578, w=320) | Right (616..872, w=256)
  const pLaunch = 'M 218 98 L 258 98'
  const pFetch = 'M 258 202 L 218 202'
  const pPeer0 = 'M 616 80 L 578 80'
  const pPeer1 = 'M 578 146 L 616 146'
  const pPeer2 = 'M 616 212 L 578 212'

  const commits = [
    {id: 'c0', lbl: 'init', cls: ''},
    {id: 'c1', lbl: 'start', cls: ''},
    {id: 'c2', lbl: 'exit', cls: 'c2-blk'},
    {id: 'c3', lbl: 'done', cls: 'c3-blk'},
  ]
  // 4 blocks * 58 + 3 gaps * 16 = 280px, centered in [258..578] -> x0 = 278
  const commitChain = commits
    .map((c, i) => {
      const cx = 278 + i * 74
      const cy = 96
      const isOk = i === 3
      const stroke = isOk ? t.okMid : t.accentMid
      const fill = isOk ? t.okSoft : t.surface
      const arrow =
        i < commits.length - 1
          ? `<line x1="${cx + 58}" y1="${cy + 19}" x2="${cx + 74}" y2="${cy + 19}" stroke="${t.line2}" stroke-width="1.3"/>`
          : ''
      return `<g class="${c.cls}">
  <rect x="${cx}" y="${cy}" width="58" height="38" rx="7" fill="${fill}" stroke="${stroke}" stroke-width="1.2"/>
  <text class="m ${isOk ? 'ok' : 'ac'}" x="${cx + 29}" y="${cy + 16}" font-size="10.5" font-weight="600" text-anchor="middle">${c.id}</text>
  <text class="m mu" x="${cx + 29}" y="${cy + 30}" font-size="9" text-anchor="middle">${c.lbl}</text>
</g>${arrow}`
    })
    .join('\n')

  const defs = `
  <marker id="parr-ac" viewBox="0 0 8 8" refX="6.5" refY="4" markerWidth="6" markerHeight="6" orient="auto">
    <path d="M1 1.5 L6.5 4 L1 6.5" fill="none" stroke="${t.accent}" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/>
  </marker>
  <marker id="parr-ok" viewBox="0 0 8 8" refX="6.5" refY="4" markerWidth="6" markerHeight="6" orient="auto">
    <path d="M1 1.5 L6.5 4 L1 6.5" fill="none" stroke="${t.ok}" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/>
  </marker>
  <marker id="parr-mu" viewBox="0 0 8 8" refX="6.5" refY="4" markerWidth="6" markerHeight="6" orient="auto">
    <path d="M1 1.5 L6.5 4 L1 6.5" fill="none" stroke="${t.line2}" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/>
  </marker>`

  const body = `
<!-- Top Eyebrow -->
<text class="m mu" x="28" y="30" font-size="10.5" font-weight="600" letter-spacing=".07em">CONTROLLER-LESS PEERS · APPEND-ONLY CAS LEDGER</text>
<text class="m su" x="872" y="30" font-size="10" text-anchor="end" letter-spacing=".05em">ZERO LOCAL PROCESS AFTER LAUNCH</text>

<path d="${pLaunch}" fill="none" stroke="${t.accent}" stroke-width="1.5" marker-end="url(#parr-ac)"/>
<path d="${pFetch}" fill="none" stroke="${t.ok}" stroke-width="1.5" marker-end="url(#parr-ok)"/>
<path d="${pPeer0}" fill="none" stroke="${t.accent}" stroke-width="1.4" marker-end="url(#parr-ac)"/>
<path d="${pPeer1}" fill="none" stroke="${t.line2}" stroke-width="1.4" marker-end="url(#parr-mu)"/>
<path d="${pPeer2}" fill="none" stroke="${t.line2}" stroke-width="1.4" stroke-dasharray="3 3" marker-end="url(#parr-mu)"/>

<!-- Left: Your Laptop -->
<g>
  <rect x="28.5" y="50.5" width="189" height="190" rx="12" fill="${t.surface}" stroke="${t.line}"/>
  <text class="d ink" x="42" y="74" font-size="14.5" font-weight="600">Your Laptop</text>
  <text class="m ac lap-on" x="205" y="74" font-size="8.8" text-anchor="end" font-weight="600">ONLINE</text>
  <text class="m wn lap-sleep" x="205" y="74" font-size="8.8" text-anchor="end" font-weight="600" opacity="0">OFFLINE</text>

  <rect x="40" y="86" width="166" height="34" rx="7" fill="${t.accentSoft}" stroke="${t.accentMid}"/>
  <text class="m ac" x="50" y="100.5" font-size="9.5" font-weight="600">1. launch</text>
  <text class="m mu" x="50" y="113" font-size="8.5">seeds ledger · starts peers</text>

  <g class="lap-body">
    <rect x="40" y="129" width="166" height="44" rx="7" fill="${t.surface2}" stroke="${t.line}" stroke-dasharray="3 3"/>
    <text class="m wn" x="123" y="148" font-size="9.3" text-anchor="middle" font-weight="500">may close / disconnect</text>
    <text class="m su" x="123" y="163" font-size="8.6" text-anchor="middle">peers finish autonomously</text>
  </g>

  <rect x="40" y="182" width="166" height="44" rx="7" fill="${t.okSoft}" stroke="${t.okMid}"/>
  <text class="m ok" x="50" y="199" font-size="9.5" font-weight="600">2. batch fetch</text>
  <text class="m mu" x="50" y="214" font-size="8.6">pulls verified outputs</text>
</g>

<!-- Center: Append-Only CAS Ledger -->
<g>
  <rect x="258.5" y="50.5" width="319" height="190" rx="12" fill="${t.accentSoft}" stroke="${t.accent}" stroke-width="1.4"/>
  <text class="d ink" x="276" y="74" font-size="14.5" font-weight="650">Append-Only CAS Ledger</text>
  <text class="m ac" x="562" y="74" font-size="8.8" text-anchor="end" font-weight="600">1 LINEAR LOG</text>
  <text class="m t2" x="276" y="88" font-size="9.2">expectedHeadOid · concurrent appends serialize</text>

  ${commitChain}

  <rect x="274" y="148" width="288" height="78" rx="8" fill="${t.surface}" stroke="${t.line}"/>
  <text class="m su" x="286" y="165" font-size="8.8" font-weight="600" letter-spacing=".05em">CONCURRENT APPEND RESOLUTION (CAS)</text>

  <g class="cas-win">
    <rect x="286" y="173" width="264" height="20" rx="4.5" fill="${t.okSoft}" stroke="${t.okMid}"/>
    <text class="m ink" x="295" y="186.5" font-size="9.3">peer-0 append @ c1</text>
    <text class="m ok" x="541" y="186.5" font-size="9" text-anchor="end" font-weight="600">✓ COMMITTED (c2)</text>
  </g>

  <g class="cas-retry">
    <rect x="286" y="198" width="264" height="20" rx="4.5" fill="${t.warnSoft}" stroke="${t.warnMid}"/>
    <text class="m ink" x="295" y="211.5" font-size="9.3">peer-1 append @ c1</text>
    <text class="m wn" x="541" y="211.5" font-size="9" text-anchor="end" font-weight="600">↻ REPLAY &amp; RETRY</text>
  </g>
</g>

<!-- Right: Autonomous Peer Boxes -->
<g>
  <rect x="616.5" y="50.5" width="255" height="58" rx="10" fill="${t.surface}" stroke="${t.accentMid}" stroke-width="1.2"/>
  <circle cx="631" cy="70" r="3.2" fill="${t.ok}"/>
  <text class="m ink" x="641" y="73.5" font-size="11" font-weight="600">peer-0</text>
  <text class="m ac" x="858" y="73.5" font-size="9" text-anchor="end" font-weight="600">RUNNING · COMMITS</text>
  <text class="m mu" x="632" y="94" font-size="9.2">claims jobs · commits logs &amp; outputs</text>

  <rect x="616.5" y="116.5" width="255" height="58" rx="10" fill="${t.surface}" stroke="${t.warnMid}"/>
  <circle cx="631" cy="136" r="3.2" fill="${t.warn}"/>
  <text class="m ink" x="641" y="139.5" font-size="11" font-weight="600">peer-1</text>
  <text class="m wn" x="858" y="139.5" font-size="9" text-anchor="end" font-weight="600">decideIdle → HANDOFF</text>
  <text class="m mu" x="632" y="160" font-size="9.2">last box hands off · no stranded work</text>

  <rect x="616.5" y="182.5" width="255" height="58" rx="10" fill="${t.surface2}" stroke="${t.line2}" stroke-dasharray="4 4"/>
  <circle cx="631" cy="202" r="3.2" fill="${t.err}"/>
  <text class="m mu" x="641" y="205.5" font-size="11" font-weight="600">peer-2</text>
  <text class="m er" x="858" y="205.5" font-size="9" text-anchor="end" font-weight="600">GONE → RETRIED</text>
  <text class="m su" x="632" y="226" font-size="9.2">peers detect crash · requeue attempt</text>
</g>

<!-- Animated SMIL Packets -->
${smilPackets(pLaunch, 1, 5.0, t.accent, {r: 3.1, opacity: '1;1;0;0;1', keyTimes: '0;.25;.32;.92;1', glowId: 'peers-glow-sm'})}
${smilPackets(pFetch, 1, 5.0, t.ok, {r: 3.1, beginOffset: -2.2, opacity: '0;0;1;1;0', keyTimes: '0;.65;.72;.95;1', glowId: 'peers-glow-sm'})}
${smilPackets(pPeer0, 2, 2.8, t.accent, {r: 2.9, glowId: 'peers-glow-sm'})}
${smilPackets(pPeer1, 1, 3.4, t.warn, {r: 2.8, beginOffset: -0.7})}
${smilPackets(pPeer2, 1, 5.2, t.err, {r: 2.6, beginOffset: -1.4, opacity: '0;1;1;0', keyTimes: '0;.2;.8;1'})}

<!-- Footer -->
<text class="m su" x="28" y="264" font-size="10">every peer replays the same proven batch rule · decideIdle (7 laws) guards the last box</text>
<text class="m mu" x="872" y="264" font-size="10" text-anchor="end">supercomputer launch · batch fetch</text>
`

  return wrapSvg(w, h, t, {
    id: 'peers',
    label: 'Controller-less peers: laptop launches and disconnects, autonomous remote peer boxes coordinate through an append-only CAS ledger with the same proven batch rule',
    css: css.join('\n'),
    defs,
    body,
    aura: {cx: 418, cy: 145, r: 340},
  })
}

// ============================================================================================================
// Build all light & dark SVGs
// ============================================================================================================
mkdirSync(HERE, {recursive: true})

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
    writeFileSync(join(HERE, file), fn(theme), 'utf8')
    written.push(file)
  }
}

console.log(`wrote ${written.length} SVGs: ${written.join(', ')}`)
