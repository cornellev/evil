// Renders every *.mmd in this folder to <name>-light.svg and <name>-dark.svg with beautiful-mermaid, styled like the
// evil Discord bot (its violet, Discord's greys, Inter, rounded corners). The READMEs show the one matching the
// reader's GitHub theme (<picture>). After editing a .mmd:
//   cd docs/diagrams && npm install && npm run render
import { readdirSync, readFileSync, writeFileSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { renderMermaidSVG } from 'beautiful-mermaid'

const here = dirname(fileURLToPath(import.meta.url))
const THEMES = {
  light: { bg: '#FFFFFF', fg: '#2E3338', muted: '#5C5E66', line: '#B5BAC1', accent: '#7C3AED', surface: '#F7F7F9', border: '#E3E5E8' },
  dark: { bg: '#0D1117', fg: '#DBDEE1', muted: '#949BA4', line: '#4E5058', accent: '#A78BFA', surface: '#232428', border: '#3A3C42' },
}
const LAYOUT = { padding: 34, nodeSpacing: 44, layerSpacing: 48 }
const BOX_PAD_X = 10   // extra room inside each box, left and right (edges enter boxes from the top and bottom)

function soften(svg) {
  return svg
    .replace(/@import url\([^)]*\);?\s*/g, '')            // GitHub images can't fetch web fonts: Inter if installed, else system sans
    .replace(/font-weight="500"/g, 'font-weight="400"')    // body text regular
    .replace(/font-weight="bold"/g, 'font-weight="600"')   // names semibold, like the bot's table headers
    .replace(/<rect x="([\d.]+)" y="([\d.]+)" width="([\d.]+)" height="([\d.]+)" rx="6" ry="6"/g,
      (_, x, y, w, h) => `<rect x="${+x - BOX_PAD_X}" y="${y}" width="${+w + 2 * BOX_PAD_X}" height="${h}" rx="10" ry="10"`)
}

// Sequence diagrams: the "loop [...]" label tag is drawn before the lifelines, which then cross it. Move each tag
// (box + text) to the end so it sits on top, and give its text the main color so it reads clearly.
function liftBlockLabels(svg) {
  const tags = []
  svg = svg.replace(/\s*<rect [^>]*fill="var\(--_group-hdr\)"[^>]*\/>\s*<text [^>]*>[^<]*<\/text>/g, (tag) => {
    tags.push(tag.trim().replace('fill="var(--_text-sec)"', 'fill="var(--_text)"'))
    return ''
  })
  return tags.length ? svg.replace(/<\/svg>\s*$/, `${tags.join('\n')}\n</svg>\n`) : svg
}

for (const file of readdirSync(here).filter((f) => f.endsWith('.mmd')).sort()) {
  const source = readFileSync(join(here, file), 'utf8')
  for (const [mode, colors] of Object.entries(THEMES)) {
    const svg = liftBlockLabels(soften(renderMermaidSVG(source, { ...colors, ...LAYOUT, transparent: true })))
    writeFileSync(join(here, file.replace(/\.mmd$/, `-${mode}.svg`)), svg)
  }
  console.log(`rendered ${file}`)
}
