package sign

import (
	"encoding/hex"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/kxj/gos3/internal/auth"
)

// PresignGetURL builds an AWS SigV4 presigned GET URL for the given path.
func PresignGetURL(scheme, host, path string, creds auth.Credentials, region string, now time.Time, expiry time.Duration) string {
	return PresignGetURLWithQuery(scheme, host, path, nil, creds, region, now, expiry)
}

// PresignGetURLWithQuery 与 PresignGetURL 相同，但额外把 extra 里的查询参数
// （例如 versionId）一并写入并参与签名 —— 服务端校验时会用请求的完整 query
// 重算 canonical query，缺少任何参数都会导致签名不匹配。
func PresignGetURLWithQuery(scheme, host, path string, extra url.Values, creds auth.Credentials, region string, now time.Time, expiry time.Duration) string {
	const service = "s3"
	now = now.UTC()
	date := now.Format("20060102")
	amzDate := now.Format(iso8601Layout)
	scope := date + "/" + region + "/" + service + "/aws4_request"

	q := url.Values{}
	for k, vs := range extra {
		for _, v := range vs {
			q.Add(k, v)
		}
	}
	q.Set("X-Amz-Algorithm", Algorithm)
	q.Set("X-Amz-Credential", creds.AccessKey+"/"+scope)
	q.Set("X-Amz-Date", amzDate)
	q.Set("X-Amz-Expires", strconv.Itoa(int(expiry/time.Second)))
	q.Set("X-Amz-SignedHeaders", "host")
	rawQuery := q.Encode()

	req := &http.Request{
		Method: http.MethodGet,
		URL:    &url.URL{Path: path, RawQuery: rawQuery},
		Host:   host,
		Header: http.Header{},
	}
	signed := []string{"host"}
	creq := canonicalRequestPresigned(req, signed, UnsignedPayload)
	sts := stringToSign(amzDate, scope, creq)
	key := signingKey(creds.SecretKey, date, region, service)
	sig := hex.EncodeToString(hmacSHA256(key, sts))

	return scheme + "://" + host + uriEncode(path, false) + "?" + rawQuery + "&X-Amz-Signature=" + sig
}
