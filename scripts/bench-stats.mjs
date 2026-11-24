#!/usr/bin/env node
// LSM vs B+ 树对照实验 —— 统计汇总脚本。
//
// 解决的问题：改造前的实验只看两轮各一条曲线，没有重复、没有离散度、没有显著性，
// 「8% 的差异」无法区分是引擎效应还是环境漂移。本脚本从 InfluxDB 拉多轮数据，
// 按 round tag 分组后给出：
//   1) 每轮吞吐 / 平均延迟（来自 count 与 dur_sum_ms，是精确的均值，不做分位数再平均）；
//   2) 跨轮中位数 + IQR（四分位距），描述离散度；
//   3) Mann-Whitney U 检验（双侧，带并列校正）给出 p 值，判别差异是否显著；
//   4) 位置效应（先跑 / 后跑）对比，用于检查 ABBA 交替是否把顺序偏差摊平。
//
// 用法：
//   node scripts/bench-stats.mjs                       # 默认查本机 InfluxDB
//   node scripts/bench-stats.mjs --out bench-results/x/report.md
//   node scripts/bench-stats.mjs --run-id 20261119-162327   # 只统计某一次运行的轮次
//   node scripts/bench-stats.mjs --selftest                 # 统计实现自检（不连库）
//
// 只依赖 Node 内置能力（fetch / fs），不引入第三方包。

import { writeFileSync, mkdirSync } from 'node:fs';
import { dirname } from 'node:path';

// ---------- 参数 ----------

function parseArgs(argv) {
  const out = {
    influxUrl: 'http://127.0.0.1:8086',
    influxToken: 'sw-token-2024',
    influxOrg: 'spring-watch',
    buckets: ['metrics_lsm', 'metrics_btree'],
    out: '',
    minRounds: 2,
    runId: '',
    // 默认窗口放宽到 30 天：用户常常是「跑完实验隔一天再出报告」，
    // 窄窗口会让数据看起来凭空消失。
    since: '-30d',
  };
  for (let i = 2; i < argv.length; i++) {
    const a = argv[i];
    const next = () => argv[++i];
    switch (a) {
      case '--influx-url': out.influxUrl = next(); break;
      case '--influx-token': out.influxToken = next(); break;
      case '--influx-org': out.influxOrg = next(); break;
      case '--buckets': out.buckets = next().split(',').map((s) => s.trim()).filter(Boolean); break;
      case '--out': out.out = next(); break;
      case '--min-rounds': out.minRounds = Number(next()); break;
      case '--run-id': out.runId = next(); break;
      case '--since': out.since = next(); break;
      case '--selftest':
        out.selftest = true;
        break;
      default:
        if (a.startsWith('--')) {
          console.error(`未知参数: ${a}`);
          process.exit(2);
        }
    }
  }
  return out;
}

const args = parseArgs(process.argv);

// ---------- InfluxDB 查询 ----------

async function flux(bucket, query) {
  const url = `${args.influxUrl.replace(/\/$/, '')}/api/v2/query?org=${encodeURIComponent(args.influxOrg)}`;
  const resp = await fetch(url, {
    method: 'POST',
    headers: {
      Authorization: `Token ${args.influxToken}`,
      'Content-Type': 'application/vnd.flux',
      Accept: 'application/csv',
    },
    body: query,
  });
  if (!resp.ok) {
    const text = await resp.text();
    throw new Error(`influx query failed (${resp.status}): ${text.slice(0, 300)}`);
  }
  return parseCSV(await resp.text());
}

// Influx 的 CSV 是带注释/分组的多段同列表头格式，这里做最小可用解析。
function parseCSV(text) {
  // Influx 的 CSV 用 CRLF 且不同 table 的列集合可能不同（缺 tag 的列会被省掉），
  // 这里逐段重置表头，并去掉 \r，避免最后一列带脏字符。
  const lines = text.split('\n').map((l) => l.replace(/\r$/, '')).filter((l) => l.length > 0 && !l.startsWith('#'));
  let header = null;
  const rows = [];
  for (const line of lines) {
    const cols = splitCSVLine(line);
    if (cols[0] === '' && cols[1] === 'result') {
      header = cols;
      continue;
    }
    if (!header) continue;
    const row = {};
    for (let i = 0; i < header.length; i++) row[header[i]] = cols[i] ?? '';
    // 只保留有数值的数据行（跳过分组空行与表头重复行）
    if (row._value === undefined || row._value === '' || row._value === null) continue;
    rows.push(row);
  }
  return rows;
}

function splitCSVLine(line) {
  const out = [];
  let cur = '';
  let quoted = false;
  for (let i = 0; i < line.length; i++) {
    const c = line[i];
    if (quoted) {
      if (c === '"' && line[i + 1] === '"') { cur += '"'; i++; }
      else if (c === '"') quoted = false;
      else cur += c;
    } else if (c === '"') quoted = true;
    else if (c === ',') { out.push(cur); cur = ''; }
    else cur += c;
  }
  out.push(cur);
  return out;
}

// 拉取两桶里与压测 / 引擎相关的全部点。
async function loadAll() {
  const rows = [];
  for (const bucket of args.buckets) {
    const q = `
from(bucket: ${JSON.stringify(bucket)})
  |> range(start: ${args.since})
  |> filter(fn: (r) => r._measurement == "bench_client" or r._measurement == "gos3_catalog")
  |> keep(columns: ["_time", "_measurement", "_field", "_value", "engine", "op", "qtype", "scan_mode", "round"])
`;
    try {
      const part = await flux(bucket, q);
      for (const r of part) rows.push({ ...r, _bucket: bucket });
      console.log(`[bench-stats] ${bucket}: ${part.length} points`);
    } catch (e) {
      console.warn(`[bench-stats] ${bucket} 查询失败，跳过: ${e.message}`);
    }
  }
  return rows;
}

// ---------- 聚合 ----------

// 按 (measurement, op, qtype, scan_mode, engine, round) 汇总单轮指标。
// 注意：count / errors / bytes / scanned 是「每 flush 间隔的增量」，求和即本轮总量；
// dur_sum_ms 是延迟总和，除以 count 得到精确均值（比对分位数再求平均更可靠）。
function aggregate(rows) {
  const groups = new Map();
  for (const r of rows) {
    const engine = r.engine || '';
    const round = r.round || '';
    if (!engine) continue;
    const key = [r._measurement, r.op || '', r.qtype || '', r.scan_mode || '', engine, round].join('|');
    let g = groups.get(key);
    if (!g) {
      g = {
        measurement: r._measurement,
        op: r.op || '',
        qtype: r.qtype || '',
        scan_mode: r.scan_mode || '',
        engine,
        round,
        count: 0,
        durSum: 0,
        errors: 0,
        bytes: 0,
        scanned: 0,
        returned: 0,
        tMin: Infinity,
        tMax: -Infinity,
        last: {},
      };
      groups.set(key, g);
    }
    const v = Number(r._value);
    if (!Number.isFinite(v)) continue;
    const t = Date.parse(r._time);
    if (Number.isFinite(t)) {
      if (t < g.tMin) g.tMin = t;
      if (t > g.tMax) g.tMax = t;
    }
    switch (r._field) {
      case 'count': g.count += v; break;
      case 'dur_sum_ms': g.durSum += v; break;
      case 'errors': g.errors += v; break;
      case 'bytes': g.bytes += v; break;
      case 'scanned': g.scanned += v; break;
      case 'returned': g.returned += v; break;
      // gauge 类：只保留最后一个值
      case 'docs': case 'disk_bytes': case 'snap_bytes': case 'snapshots':
      case 'heap_bytes': case 'gen': case 'dropped': case 'queue_len':
      case 'applied_seq': case 'queue_cap': case 'pending_wal': case 'since_snap':
        g.last[r._field] = v;
        break;
    }
  }
  return [...groups.values()];
}

// ---------- 统计工具 ----------

function median(xs) {
  if (xs.length === 0) return NaN;
  const s = [...xs].sort((a, b) => a - b);
  const m = Math.floor(s.length / 2);
  return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2;
}

function quantile(xs, q) {
  if (xs.length === 0) return NaN;
  const s = [...xs].sort((a, b) => a - b);
  if (s.length === 1) return s[0];
  const pos = (s.length - 1) * q;
  const lo = Math.floor(pos);
  const hi = Math.ceil(pos);
  if (lo === hi) return s[lo];
  return s[lo] + (s[hi] - s[lo]) * (pos - lo);
}

function iqr(xs) {
  return { q1: quantile(xs, 0.25), q3: quantile(xs, 0.75), iqr: quantile(xs, 0.75) - quantile(xs, 0.25) };
}

// Mann-Whitney U 检验（双侧）。
//
// 并列值（ties）用平均秩处理。组合数 <= 50 万时用**精确组合枚举**（对 ties 也严格成立），
// 否则退化为带并列校正与连续性校正的正态近似。
function mannWhitney(a, b) {
  const n1 = a.length;
  const n2 = b.length;
  if (n1 === 0 || n2 === 0) return { u: NaN, p: NaN, method: 'n/a' };

  const N = n1 + n2;
  const all = [...a.map((v) => ({ v, g: 0 })), ...b.map((v) => ({ v, g: 1 }))];
  all.sort((x, y) => x.v - y.v);

  // 平均秩（乘 2 保存，避免 .5 小数；最后统一除 2）
  const rank2 = new Array(N);
  let i = 0;
  while (i < N) {
    let j = i;
    while (j + 1 < N && all[j + 1].v === all[i].v) j++;
    const avg2 = i + j + 2;
    for (let k = i; k <= j; k++) rank2[k] = avg2;
    i = j + 1;
  }

  let r1_2 = 0;
  for (let k = 0; k < N; k++) if (all[k].g === 0) r1_2 += rank2[k];
  const u1_2 = r1_2 - n1 * (n1 + 1); // 2*U1
  const mu2 = n1 * n2;               // 2*mu
  const u1 = u1_2 / 2;
  const u2 = n1 * n2 - u1;
  const u = Math.min(u1, u2);
  const dev = Math.abs(u1_2 - mu2);

  const combos = binom(N, n1);
  if (combos <= 500000) {
    let extreme = 0;
    let total = 0;
    forEachCombination(N, n1, (idxSet) => {
      let s2 = 0;
      for (let k = 0; k < idxSet.length; k++) s2 += rank2[idxSet[k]];
      const cu1_2 = s2 - n1 * (n1 + 1);
      if (Math.abs(cu1_2 - mu2) >= dev - 1e-9) extreme++;
      total++;
    });
    return { u, u1, u2, p: Math.min(1, extreme / total), method: `exact(${total})` };
  }

  // 正态近似：并列校正 + 连续性校正
  let tieSum = 0;
  for (let k = 0; k < N;) {
    let j = k;
    while (j + 1 < N && all[j + 1].v === all[k].v) j++;
    const t = j - k + 1;
    if (t > 1) tieSum += t ** 3 - t;
    k = j + 1;
  }
  const sigma2 = ((n1 * n2) / 12) * ((N + 1) - (tieSum / (N * (N - 1))));
  const sigma = Math.sqrt(sigma2);
  const z = sigma === 0 ? 0 : (dev / 2 - Math.min(u1, u2) - 0.5) / sigma;
  const zz = sigma === 0 ? 0 : (Math.abs(u1 - (n1 * n2) / 2) - 0.5) / sigma;
  const p = 2 * (1 - normalCDF(Math.abs(zz)));
  void z;
  return { u, u1, u2, p: Math.min(1, Math.max(0, p)), method: 'normal-approx' };
}

function binom(n, k) {
  if (k < 0 || k > n) return 0;
  k = Math.min(k, n - k);
  let logv = 0;
  for (let i = 1; i <= k; i++) logv += Math.log(n - k + i) - Math.log(i);
  return Math.exp(logv);
}

// forEachCombination 以字典序枚举 0..n-1 中所有 k 元组合。
function forEachCombination(n, k, fn) {
  const idx = Array.from({ length: k }, (_, i) => i);
  for (;;) {
    fn(idx);
    let i = k - 1;
    while (i >= 0 && idx[i] === i + n - k) i--;
    if (i < 0) return;
    idx[i]++;
    for (let j = i + 1; j < k; j++) idx[j] = idx[j - 1] + 1;
  }
}

function normalCDF(x) {
  // Abramowitz-Stegun 7.1.26
  const t = 1 / (1 + 0.2316419 * Math.abs(x));
  const d = 0.3989422804014327 * Math.exp(-x * x / 2);
  const p = d * t * (0.319381530 + t * (-0.356563782 + t * (1.781477937 + t * (-1.821255978 + t * 1.330274429))));
  return x >= 0 ? 1 - p : p;
}

function fmt(n, digits = 2) {
  if (!Number.isFinite(n)) return '—';
  return n.toFixed(digits);
}

function fmtP(p) {
  if (!Number.isFinite(p)) return '—';
  if (p < 0.001) return '<0.001';
  return p.toFixed(3);
}

function pMark(p) {
  if (!Number.isFinite(p)) return '';
  if (p < 0.01) return '**';
  if (p < 0.05) return '*';
  return '';
}

// ---------- 主流程 ----------

function main() {
  return (async () => {
    console.log(`[bench-stats] 查询 ${args.influxUrl} 桶=${args.buckets.join(',')}`);
    const rows = await loadAll();
    if (rows.length === 0) {
      console.error('[bench-stats] 没有任何数据，先跑实验（scripts/run-bench-docker.sh）');
      process.exit(1);
    }
    // 只统计本次运行的轮次：不同批次的数据混在一起会把「一轮」的时间跨度
    // 拉长到几十分钟，吞吐被算成几十分之一（改造前确实踩过这个坑）。
    let aggs = aggregate(rows);
    if (args.runId) {
      const before = aggs.length;
      // 指定 run-id 时只保留该批次的轮次：历史遗留的无 round 数据若混进来，
      // 会被当成「同一轮」，时间跨度被拉到几十分钟，吞吐算成几十分之一。
      // 例外：gauge 行（gos3_catalog 且 op 为空）本身就没有 round tag，
      // 它是周期状态快照而非「某一轮」，必须保留，否则第三节永远是空表。
      aggs = aggs.filter(
        (g) => (g.round && g.round.startsWith(args.runId)) || (g.measurement === 'gos3_catalog' && g.op === ''),
      );
      console.log(`[bench-stats] 按 run-id=${args.runId} 过滤：${before} -> ${aggs.length} 组`);
    }

    // 按 (measurement, op, qtype, scan_mode) 作为指标维度
    const dims = new Map();
    for (const g of aggs) {
      const k = [g.measurement, g.op, g.qtype, g.scan_mode].join('|');
      if (!dims.has(k)) dims.set(k, { measurement: g.measurement, op: g.op, qtype: g.qtype, scan_mode: g.scan_mode, engines: new Map() });
      const d = dims.get(k);
      if (!d.engines.has(g.engine)) d.engines.set(g.engine, []);
      d.engines.get(g.engine).push(g);
    }

    const md = [];
    const ts = new Date().toISOString();
    md.push('# LSM vs B+ 树对照实验 · 统计汇总');
    md.push('');
    md.push(`> 生成时间：${ts}`);
    md.push(`> 数据源：${args.influxUrl}（bucket：${args.buckets.join(' / ')}）`);
    md.push('');
    md.push('## 统计口径');
    md.push('');
    md.push('| 指标 | 计算方式 | 为什么这样算 |');
    md.push('| --- | --- | --- |');
    md.push('| 每轮吞吐 ops/s | Σcount ÷ 本轮时间跨度 | count 是每个 flush 间隔的增量，求和即本轮总量 |');
    md.push('| 每轮平均延迟 ms | Σdur_sum_ms ÷ Σcount | 精确均值；避免「先把分位数按窗口平均」这种统计上错误的做法 |');
    md.push('| 跨轮中位数 | 各轮值的中位数 | 抗离群点，比均值更适合小样本 |');
    md.push('| IQR | Q3 − Q1 | 描述轮间离散度，用来判断差异是否淹没在噪声里 |');
    md.push('| p 值 | Mann-Whitney U（双侧） | 不假设正态；小样本用精确枚举，大样本用带并列校正的正态近似 |');
    md.push('');
    md.push('> 判读规则：p ≥ 0.05 视为「无法区分」；同时要求 **效应量 > IQR** 才认为差异具备实际意义。');
    md.push('');

    // 数据充分性告警：单轮数据无法做统计检验，必须显式提示，避免被误读成结论。
    const roundsSeen = new Set(aggs.map((g) => g.round).filter(Boolean));
    const enginesSeen = new Set(aggs.map((g) => g.engine).filter(Boolean));
    const perEngineRounds = new Map();
    for (const g of aggs) {
      if (!g.engine) continue;
      if (!perEngineRounds.has(g.engine)) perEngineRounds.set(g.engine, new Set());
      if (g.round) perEngineRounds.get(g.engine).add(g.round);
    }
    const minRoundsPerEngine = Math.min(
      ...[...perEngineRounds.values()].map((s) => s.size || 1),
    );
    const warnings = [];
    if (roundsSeen.size === 0) {
      warnings.push('**数据中没有 round tag**：说明它来自旧版编排（单轮、无轮次标记）。' +
        '本报告只能给出「每轮一条」的对比，**不构成统计结论**；请用新版 scripts/run-bench-docker.sh 重跑。');
    } else if (minRoundsPerEngine < args.minRounds) {
      warnings.push(`**每引擎有效轮次不足**（最少 ${minRoundsPerEngine} 轮，建议 ≥ ${args.minRounds}）：` +
        '样本太小，p 值几乎没有判别力，宁可报告「无法区分」。');
    }
    if (enginesSeen.size < 2) {
      warnings.push('**只发现一个引擎的数据**：无法做对照，请检查两个 bucket 是否都有数据。');
    }
    if (warnings.length > 0) {
      md.push('## ⚠ 数据充分性告警');
      md.push('');
      for (const w of warnings) md.push(`- ${w}`);
      md.push('');
    }

    // 汇总表
    const summaryRows = [];
    const chartData = [];
    for (const d of dims.values()) {
      const engines = [...d.engines.keys()].sort();
      if (engines.length < 2) continue;
      // gauge 维度（op 为空）没有 count/dur，不参与吞吐与延迟对比。
      if (d.op === '' && d.measurement === 'gos3_catalog') continue;

      const perEngine = {};
      for (const e of engines) {
        const gs = d.engines.get(e);
        const throughput = gs.map((g) => {
          const span = (g.tMax - g.tMin) / 1000;
          return span > 0 ? g.count / span : NaN;
        }).filter(Number.isFinite);
        const meanms = gs.map((g) => (g.count > 0 ? g.durSum / g.count : NaN)).filter(Number.isFinite);
        perEngine[e] = { gs, throughput, meanms };
      }

      const roundCount = Math.min(...engines.map((e) => perEngine[e].gs.length));
      const label = `${d.measurement}/${d.op || '-'}${d.qtype ? '/' + d.qtype : ''}${d.scan_mode ? '[' + d.scan_mode + ']' : ''}`;

      for (const metric of ['throughput', 'meanms']) {
        const a = perEngine[engines[0]][metric];
        const b = perEngine[engines[1]][metric];
        if (a.length === 0 || b.length === 0) continue;
        const mw = mannWhitney(a, b);
        const ia = iqr(a);
        const ib = iqr(b);
        const ma = median(a);
        const mb = median(b);
        const delta = ma === 0 ? NaN : ((mb - ma) / ma) * 100;
        const noise = Math.max(ia.iqr, ib.iqr);
        const signal = Math.abs(mb - ma);
        const verdict = !Number.isFinite(mw.p)
          ? '样本不足'
          : mw.p < 0.05 && signal > noise
            ? (mb > ma ? `${engines[1]} 显著更优` : `${engines[0]} 显著更优`)
            : '无法区分（差异不显著或小于轮间噪声）';

        summaryRows.push({
          label, metric, engines, ma, mb, ia, ib, delta, mw, verdict, roundCount, signal, noise,
        });
        chartData.push({ label, metric, engines, ma, mb });
      }
    }

    md.push('## 一、主结果表');
    md.push('');
    if (summaryRows.length === 0) {
      md.push('_没有可用于对比的数据（需要至少两个引擎、且每轮带 engine tag）。_');
    } else {
      // 表头用真实引擎名（sort 后顺序不一定 lsm 在前），避免读表时张冠李戴。
      const e0 = summaryRows[0].engines[0];
      const e1 = summaryRows[0].engines[1];
      md.push(`| 指标 | 度量 | ${e0} 中位数 | ${e0} IQR | ${e1} 中位数 | ${e1} IQR | ${e1} 相对 ${e0} | p 值 | 结论 |`);
      md.push('| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |');
      for (const r of summaryRows) {
        const unit = r.metric === 'throughput' ? 'ops/s' : 'ms';
        md.push(
          `| ${r.label} | ${r.metric === 'throughput' ? '吞吐' : '平均延迟'} | ${fmt(r.ma, r.metric === 'throughput' ? 0 : 3)} ${unit}` +
          ` | ±${fmt(r.ia.iqr, r.metric === 'throughput' ? 0 : 3)}` +
          ` | ${fmt(r.mb, r.metric === 'throughput' ? 0 : 3)} ${unit}` +
          ` | ±${fmt(r.ib.iqr, r.metric === 'throughput' ? 0 : 3)}` +
          ` | ${Number.isFinite(r.delta) ? (r.delta >= 0 ? '+' : '') + fmt(r.delta, 1) + '%' : '—'}` +
          ` | ${fmtP(r.mw.p)}${pMark(r.mw.p)} (${r.mw.method})` +
          ` | ${r.verdict} |`,
        );
      }
      md.push('');
      md.push('（`*` p<0.05，`**` p<0.01。结论一列同时要求「统计显著」与「效应量大于轮间 IQR」，避免把环境漂移误读成引擎优势。）');
    }
    md.push('');

    // 位置效应
    md.push('## 二、位置效应检查（ABBA 交替是否奏效）');
    md.push('');
    md.push('把每轮的全局序号按「先跑 / 后跑」分组，比较同引擎在奇数位与偶数位的差异。');
    md.push('如果位置效应很大，说明环境漂移仍然主导，任何跨引擎比较都要打折扣。');
    md.push('');
    const posRows = [];
    for (const d of dims.values()) {
      const engines = [...d.engines.keys()].sort();
      if (engines.length < 2) continue;
      for (const e of engines) {
        const gs = d.engines.get(e).slice().sort((x, y) => roundNum(x.round) - roundNum(y.round));
        if (gs.length < 2) continue;
        const first = gs.filter((g) => roundNum(g.round) % 2 === 1).map((g) => (g.count > 0 ? g.durSum / g.count : NaN)).filter(Number.isFinite);
        const second = gs.filter((g) => roundNum(g.round) % 2 === 0).map((g) => (g.count > 0 ? g.durSum / g.count : NaN)).filter(Number.isFinite);
        if (first.length === 0 || second.length === 0) continue;
        const m1 = median(first);
        const m2 = median(second);
        posRows.push({
          label: `${d.measurement}/${d.op || '-'}${d.qtype ? '/' + d.qtype : ''}${d.scan_mode ? '[' + d.scan_mode + ']' : ''}`,
          engine: e, m1, m2, drift: m1 === 0 ? NaN : ((m2 - m1) / m1) * 100,
        });
      }
    }
    if (posRows.length === 0) {
      md.push('_轮次数不足（每引擎至少 2 轮）或缺少 round tag，无法评估位置效应。_');
    } else {
      md.push('| 指标 | 引擎 | 奇数轮平均延迟 ms | 偶数轮平均延迟 ms | 位置偏差 |');
      md.push('| --- | --- | ---: | ---: | ---: |');
      for (const r of posRows) {
        md.push(`| ${r.label} | ${r.engine} | ${fmt(r.m1, 3)} | ${fmt(r.m2, 3)} | ${Number.isFinite(r.drift) ? (r.drift >= 0 ? '+' : '') + fmt(r.drift, 1) + '%' : '—'} |`);
      }
    }
    md.push('');

    // 引擎侧状态（写放大 / 空间占用）
    md.push('## 三、写放大与空间占用（引擎侧 gauge）');
    md.push('');
    md.push('两套引擎共用同一份 WAL / 快照 / 恢复代码，因此 `磁盘字节` 由文档数与编码格式决定，');
    md.push('它的用途是**校验两轮数据规模可比**（差异应 < 数个百分点），不能用来证明结构优劣；');
    md.push('真正反映有序结构内存开销的是 `堆内存`（受 GC 时机影响，只作量级参考）。');
    md.push('');
    const gaugeFields = ['docs', 'disk_bytes', 'snap_bytes', 'snapshots', 'heap_bytes', 'gen', 'dropped'];
    const gaugeRows = [];
    // gauge 行的 round 为空（它是周期上报的状态快照，不属于某一轮），
    // 因此不能按 round 过滤，直接取每个引擎最后一次采样。
    for (const d of dims.values()) {
      if (d.measurement !== 'gos3_catalog' || d.op !== '') continue;
      for (const [engine, gs] of d.engines) {
        const last = gs[gs.length - 1]?.last || {};
        if (Object.keys(last).length === 0) continue;
        gaugeRows.push({ engine, last });
      }
    }
    if (gaugeRows.length === 0) {
      md.push('_未采集到 gauge（需要 server 侧 -metrics-influx-url 且开启 catalog）。_');
    } else {
      md.push('| 引擎 | docs | 索引目录字节 | 快照字节 | 快照次数 | 堆内存 | gen | dropped |');
      md.push('| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |');
      for (const r of gaugeRows) {
        const f = r.last;
        md.push(
          `| ${r.engine} | ${fmt(f.docs, 0)} | ${fmt(f.disk_bytes, 0)} | ${fmt(f.snap_bytes, 0)} |` +
          ` ${fmt(f.snapshots, 0)} | ${fmt(f.heap_bytes, 0)} | ${fmt(f.gen, 0)} | ${fmt(f.dropped, 0)} |`,
        );
      }
      md.push('');
      md.push('> `snapshots > 0` 说明快照轮转路径确实跑到了；`gen` 只在「无 manifest 首次启动」或「不一致全量重建」时才增长，');
      md.push('> 若某引擎 gen 明显更大，说明它发生了额外的重建，该轮数据应单独标注。');
    }
    md.push('');

    // mermaid 图
    md.push('## 四、可视化');
    md.push('');
    md.push('### 4.1 实验编排流程');
    md.push('');
    md.push('```mermaid');
    md.push('flowchart TD');
    md.push('  A[开始] --> B[构建镜像]');
    md.push('  B --> C{轮次 i=1..N}');
    md.push('  C --> D[删除本引擎数据卷<br/>冷启动]');
    md.push('  D --> E[启动 server<br/>engine=lsm/btree]');
    md.push('  E --> F[seed 灌库]');
    md.push('  F --> G[put / query / delete]');
    md.push('  G --> H[采集 status<br/>docs/disk/heap]');
    md.push('  H --> I[停服务<br/>保留 InfluxDB 卷]');
    md.push('  I --> C');
    md.push('  C -->|N 轮结束| J[按 round tag 分组统计]');
    md.push('  J --> K[中位数 / IQR / MWU 检验]');
    md.push('  K --> L[输出报告]');
    md.push('```');
    md.push('');
    md.push('### 4.2 延迟对比（中位数，ms；越短越好）');
    md.push('');
    const latencyDims = summaryRows.filter((r) => r.metric === 'meanms');
    if (latencyDims.length > 0) {
      md.push('```mermaid');
      md.push('xychart-beta');
      md.push('  title "平均延迟中位数对比（ms）"');
      md.push('  x-axis [' + latencyDims.map((r) => `"${shortLabel(r.label)}"`).join(', ') + ']');
      md.push('  y-axis "ms" 0 --> ' + Math.ceil(Math.max(...latencyDims.flatMap((r) => [r.ma, r.mb]).filter(Number.isFinite)) * 1.2 || 1));
      md.push('  bar [' + latencyDims.map((r) => fmt(r.ma, 2)).join(', ') + ']');
      md.push('  bar [' + latencyDims.map((r) => fmt(r.mb, 2)).join(', ') + ']');
      md.push('```');
      md.push('');
      md.push(`> 第一组柱为 ${latencyDims[0].engines[0]}，第二组为 ${latencyDims[0].engines[1]}。`);
    } else {
      md.push('_无延迟数据。_');
    }
    md.push('');
    md.push('### 4.3 结论判读树');
    md.push('');
    md.push('```mermaid');
    md.push('flowchart LR');
    md.push('  A[p 值] --> B{p < 0.05?}');
    md.push('  B -->|否| C[无法区分<br/>只能报告等价性]');
    md.push('  B -->|是| D{效应量 > IQR?}');
    md.push('  D -->|否| E[差异淹没在轮间噪声<br/>不可归因]');
    md.push('  D -->|是| F[差异可归因于引擎]');
    md.push('```');
    md.push('');

    const text = md.join('\n') + '\n';
    if (args.out) {
      mkdirSync(dirname(args.out), { recursive: true });
      writeFileSync(args.out, text, 'utf8');
      console.log(`[bench-stats] 报告已写入 ${args.out}`);
    } else {
      process.stdout.write(text);
    }
  })();
}

// roundNum 取 round tag 的**末尾**序号（形如 "20261119-154747-r3" -> 3），
// 用于位置效应分析（奇数位=先跑，偶数位=后跑）。
function roundNum(r) {
  const m = /(\d+)\s*$/.exec(r || '');
  return m ? Number(m[1]) : 0;
}

// shortLabel 把「measurement/op/qtype[scan_mode]」压成图轴可读的短标签，
// 保留 qtype 前缀避免同类指标重名（原实现会输出两个 "search"）。
function shortLabel(label) {
  const m = /^([^/]+)\/([^/[]+)(?:\/([^/[\]]+))?(?:\[([^\]]+)\])?$/.exec(label);
  if (!m) return label.slice(0, 18);
  const [, meas, op, qtype, scan] = m;
  const base = meas === 'bench_client' ? '' : meas.replace('gos3_catalog', 'ix') + ':';
  const parts = [base + op];
  if (qtype) parts.push(qtype);
  if (scan) parts.push('(' + scan + ')');
  return parts.join(' ');
}

// --selftest：单元自检（不连 InfluxDB），用于确认统计实现没写错。
if (args.selftest) {
  const cases = [
    { a: [1, 2, 3, 4, 5], b: [6, 7, 8, 9, 10], want: 'p<0.05' },
    { a: [1, 2, 3, 4, 5], b: [1, 2, 3, 4, 5], want: 'p=1' },
    // 3v3 全分离：组合数 C(6,3)=20，双侧精确 p 的下限就是 2/20 = 0.1
    { a: [10, 11, 12], b: [1, 2, 3], want: 'p<=0.1' },
  ];
  let bad = 0;
  for (const c of cases) {
    const r = mannWhitney(c.a, c.b);
    const ok = c.want === 'p<0.05' ? r.p < 0.05 : c.want === 'p=1' ? r.p === 1 : r.p <= 0.1 + 1e-9;
    console.log(`MWU(${c.a}) vs (${c.b}) -> U=${r.u} p=${fmtP(r.p)} (${r.method}) ${ok ? 'OK' : 'FAIL'}`);
    if (!ok) bad++;
  }
  // median / quantile 基本性质
  const checks = [
    [median([3, 1, 2]), 2],
    [median([4, 1, 3, 2]), 2.5],
    [quantile([1, 2, 3, 4, 5], 0.5), 3],
    [iqr([1, 2, 3, 4, 5]).iqr, 2],
  ];
  for (const [got, want] of checks) {
    const ok = Math.abs(got - want) < 1e-9;
    console.log(`stat -> ${got} (want ${want}) ${ok ? 'OK' : 'FAIL'}`);
    if (!ok) bad++;
  }
  process.exit(bad === 0 ? 0 : 1);
}

main().catch((e) => {
  console.error('[bench-stats] 失败:', e.message);
  process.exit(1);
});
