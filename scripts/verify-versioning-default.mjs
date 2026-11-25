// 端到端校验「版本控制默认开启」：
// 建桶 -> 查版本状态(应为 Enabled) -> 覆盖写 -> 旧版本仍可读 -> 删除生成删除标记。
//
// 用法：GOS3_ENDPOINT=127.0.0.1:9000 node scripts/verify-versioning-default.mjs
import crypto from 'node:crypto';

const HOST = (process.env.GOS3_ENDPOINT || '127.0.0.1:9000').trim();
const AK = process.env.GOS3_ACCESS_KEY || 'minioadmin';
const SK = process.env.GOS3_SECRET_KEY || 'minioadmin';
const REGION = 'us-east-1';
const SERVICE = 's3';

function hmac(key, data) { return crypto.createHmac('sha256', key).update(data, 'utf8').digest(); }
function sha256hex(data) { return crypto.createHash('sha256').update(data).digest('hex'); }

function signKey(secret, date, region, service) {
  const kDate = hmac('AWS4' + secret, date);
  const kRegion = hmac(kDate, region);
  const kService = hmac(kRegion, service);
  return hmac(kService, 'aws4_request');
}

// 发送一个已签名的 S3 请求。body 为字符串（PUT 传内容，GET 传空）。
function request(method, path, query = {}, body = '', extraHeaders = {}) {
  const now = new Date();
  const amzDate = now.toISOString().replace(/[-:]/g, '').replace(/\.\d{3}Z$/, 'Z');
  const dateStamp = amzDate.slice(0, 8);
  const payloadHash = sha256hex(body);

  const headers = {
    host: HOST,
    'x-amz-content-sha256': payloadHash,
    'x-amz-date': amzDate,
    ...extraHeaders,
  };
  if (body) headers['content-length'] = String(Buffer.byteLength(body));

  // 规范化查询串（按键排序，RFC3986 编码）。空值表示「flag 形式」的参数（如 ?versioning），
  // 必须保留成 "key="，否则服务端 query.Has() 判断不到。
  const qkeys = Object.keys(query).sort();
  const canonicalQuery = qkeys.map(k => `${encodeURIComponent(k)}=${encodeURIComponent(query[k] ?? '')}`).join('&');

  const headerKeys = Object.keys(headers).map(h => h.toLowerCase()).sort();
  const canonicalHeaders = headerKeys.map(k => `${k}:${String(headers[Object.keys(headers).find(h => h.toLowerCase() === k)]).trim()}\n`).join('');
  const signedHeaders = headerKeys.join(';');

  const canonicalRequest = [method, path, canonicalQuery, canonicalHeaders, signedHeaders, payloadHash].join('\n');
  const scope = `${dateStamp}/${REGION}/${SERVICE}/aws4_request`;
  const stringToSign = ['AWS4-HMAC-SHA256', amzDate, scope, sha256hex(canonicalRequest)].join('\n');

  const signature = crypto.createHmac('sha256', signKey(SK, dateStamp, REGION, SERVICE)).update(stringToSign, 'utf8').digest('hex');
  headers['authorization'] = `AWS4-HMAC-SHA256 Credential=${AK}/${scope}, SignedHeaders=${signedHeaders}, Signature=${signature}`;

  const url = `http://${HOST}${path}${canonicalQuery ? '?' + canonicalQuery : ''}`;
  return fetch(url, { method, headers, body: body || undefined });
}

let pass = 0, fail = 0;
function check(name, cond, extra = '') {
  if (cond) { pass++; console.log(`  PASS ${name}`); }
  else { fail++; console.log(`  FAIL ${name} ${extra}`); }
}

(async () => {
  const bucket = 'vtest-' + Date.now();

  // 1) 建桶
  let r = await request('PUT', `/${bucket}`);
  check('make bucket', r.status === 200, `status=${r.status} ${await r.text()}`);

  // 2) 查版本控制状态：默认应为 Enabled
  r = await request('GET', `/${bucket}`, { versioning: '' });
  const vbody = await r.text();
  check('GET ?versioning -> Enabled', r.status === 200 && /<Status>Enabled<\/Status>/.test(vbody), `status=${r.status} body=${vbody}`);

  // 3) 覆盖写同一 key 两次，取回两个 versionId
  r = await request('PUT', `/${bucket}/a.txt`, {}, 'one');
  const v1 = r.headers.get('x-amz-version-id');
  check('put v1 returns x-amz-version-id', r.status === 200 && !!v1, `status=${r.status} vid=${v1}`);

  r = await request('PUT', `/${bucket}/a.txt`, {}, 'two');
  const v2 = r.headers.get('x-amz-version-id');
  check('put v2 returns distinct x-amz-version-id', r.status === 200 && !!v2 && v2 !== v1, `vid2=${v2} vid1=${v1}`);

  // 4) 最新版本内容 = two
  r = await request('GET', `/${bucket}/a.txt`);
  let body = await r.text();
  check('latest content = two', r.status === 200 && body === 'two', `status=${r.status} body=${body}`);

  // 5) 旧版本仍可读（旧版本没有被覆盖丢）
  r = await request('GET', `/${bucket}/a.txt`, { versionId: v1 });
  body = await r.text();
  check('old version still readable = one', r.status === 200 && body === 'one', `status=${r.status} body=${body}`);

  // 6) 列版本：应有 2 个版本
  r = await request('GET', `/${bucket}`, { versions: '' });
  body = await r.text();
  const versionCount = (body.match(/<VersionId>/g) || []).length;
  check('list versions returns 2 versions', r.status === 200 && versionCount === 2, `status=${r.status} count=${versionCount}`);

  // 7) 删除对象 -> 生成删除标记：最新不可见，旧版本仍可读
  r = await request('DELETE', `/${bucket}/a.txt`);
  check('delete object', r.status === 204 || r.status === 200, `status=${r.status}`);
  const marker = r.headers.get('x-amz-version-id');

  r = await request('GET', `/${bucket}/a.txt`);
  // 删除标记是最新版本：S3 语义是 405 MethodNotAllowed + x-amz-delete-marker 头。
  check('latest hidden after delete (delete marker)',
    r.status === 405 && r.headers.get('x-amz-delete-marker') === 'true',
    `status=${r.status} marker=${r.headers.get('x-amz-delete-marker')}`);

  r = await request('GET', `/${bucket}/a.txt`, { versionId: v1 });
  body = await r.text();
  check('old version survives delete', r.status === 200 && body === 'one', `status=${r.status} body=${body}`);

  // 8) 列版本：2 个版本 + 1 个删除标记 = 3
  r = await request('GET', `/${bucket}`, { versions: '' });
  body = await r.text();
  const markerCount = (body.match(/<DeleteMarker>/g) || []).length;
  check('delete marker recorded', markerCount === 1, `markers=${markerCount}`);

  console.log(`\n== result: ${pass} passed, ${fail} failed ==`);
  process.exit(fail > 0 ? 1 : 0);
})().catch(e => { console.error('ERROR', e); process.exit(2); });
