/**
 * z-etl 纯逻辑的行为级测试（node --test，仅用 node:test；不引 react/vite，无需 node_modules）。
 *
 * 覆盖 src/lib 两个零依赖真源模块：
 *   operators.js —— 算子分类（kindOf）、样式表、目录完整性（有示例才有示例可点、有配置项无遗漏）
 *   dag.js       —— 拓扑分层（layerNodes：最长路径、去自环、忽略悬空边）、只读 SVG 渲染（dagSvg：节点、指标叠加、琥珀高亮、选中态）
 */
import test from 'node:test'
import assert from 'node:assert/strict'
import {
    kindOf, KIND_STYLE, KIND_TAG, CONFIG_KEYS, EXAMPLES,
} from './src/lib/operators.js'
import {esc, fmtTime, layerNodes, dagSvg} from './src/lib/dag.js'

test('kindOf：源 / 汇 / 有状态 / 变换 四类归类', () => {
    assert.equal(kindOf('jdbc.source'), 'source')
    assert.equal(kindOf('pipeline.ref'), 'source')
    assert.equal(kindOf('jdbc.sink'), 'sink')
    assert.equal(kindOf('aggregate'), 'stateful')
    assert.equal(kindOf('window.aggregate'), 'stateful')
    assert.equal(kindOf('filter'), 'transform')
    assert.equal(kindOf(''), 'transform')
})

test('算子目录：每个算子都能归类，且 KIND_STYLE / KIND_TAG 四类齐全', () => {
    assert.deepEqual(Object.keys(KIND_STYLE).sort(), ['sink', 'source', 'stateful', 'transform'])
    assert.deepEqual(Object.keys(KIND_TAG).sort(), ['SINK', 'SOURCE', 'STATEFUL', 'TRANSFORM'])
    for (const type of Object.keys(EXAMPLES)) {
        const k = kindOf(type)
        assert.ok(KIND_STYLE[k], `算子 ${type} 的 style 缺失（kind=${k}）`)
    }
})

test('算子目录：CONFIG_KEYS 只给 EXAMPLES 里存在的算子配键（悬空键即文档漂移）', () => {
    const dangling = Object.keys(CONFIG_KEYS).filter((k) => !(k in EXAMPLES))
    assert.deepEqual(dangling, [], `CONFIG_KEYS 有 EXAMPLES 里不存在的键：${dangling.join(', ')}`)
})

test('有源算子必须提供示例配置（没有示例的源点「示例」无反应）', () => {
    const sourceTypes = Object.keys(EXAMPLES).filter((t) => kindOf(t) === 'source')
    assert.ok(sourceTypes.length >= 8, `源算子太少：${sourceTypes.length}`)
    for (const t of sourceTypes) {
        assert.ok(EXAMPLES[t] && typeof EXAMPLES[t] === 'object', `${t} 缺示例配置`)
    }
})

test('esc：转义 & < > 三个 HTML 特殊字符', () => {
    assert.equal(esc('<a&b>'), '&lt;a&amp;b&gt;')
    assert.equal(esc('a"b'), 'a"b')
})

test('fmtTime：空值与合法时间戳', () => {
    assert.equal(fmtTime(null), '—')
    assert.equal(fmtTime(''), '—')
    assert.equal(fmtTime('2026-01-02T03:04:05'), '2026-01-02 03:04:05')
})

test('layerNodes：最长路径分层，自环忽略，悬空边忽略，孤立节点落第 0 层', () => {
    const {layer, columns} = layerNodes(
        [{id: 'a'}, {id: 'b'}, {id: 'c'}, {id: 'd'}],
        [{from: 'a', to: 'b'}, {from: 'b', to: 'c'}, {from: 'a', to: 'c'}, {from: 'c', to: 'c'}, {from: 'a', to: 'zzz'}],
    )
    assert.equal(layer.a, 0)
    assert.equal(layer.d, 0, '无入边的孤立节点落第 0 层')
    assert.equal(layer.c, 2, '最长路径 a→b→c 让 c 落第 3 层')
    assert.equal(columns.length, 3)
    const layers = columns.map((col) => col.map((n) => n.id).sort().join(','))
    assert.deepEqual(layers, ['a,d', 'b', 'c'])
})

test('dagSvg：空图返回空串', () => {
    assert.equal(dagSvg({nodes: [], edges: []}), '')
})

test('dagSvg：节点渲染、运行指标叠加、丢数高亮琥珀、选中态加粗', () => {
    const svg = dagSvg(
        {
            nodes: [{id: 'src', type: 'inline.source'}, {id: 'out', type: 'collect.sink'}],
            edges: [{from: 'src', to: 'out'}],
        },
        {src: {'records-in': 10, 'records-out': 5}},
    )
    assert.match(svg, /^<svg /)
    assert.match(svg, /data-node="src"/)
    assert.match(svg, /in 10 · out 5/)
    assert.match(svg, /#d48806/, '丢数节点应高亮琥珀色')
    assert.match(svg, /marker-end="url\(#arw\)"/, '边应带箭头')

    const selected = dagSvg(
        {nodes: [{id: 'a', type: 'filter'}, {id: 'b', type: 'console.sink'}], edges: [{from: 'a', to: 'b'}]},
        null,
        'b',
    )
    assert.match(selected, /stroke-width="3"/, '选中节点描边加粗')
    assert.match(selected, /尚无运行指标/, '无指标时 title 提示')
})
