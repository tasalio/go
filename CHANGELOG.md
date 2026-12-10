# Changelog

## 0.2.1

### Fixes

- Tags, from `Options.Tags`, `SetTag` or a call's `Tags`, and traits passed to `Identify` or `SetTraits` now read `[Filtered]` under a key matching the redaction list or `RedactedKeys`, like properties, context, breadcrumb data, span and log attributes already did.
- Spans from an existing OpenTelemetry setup keep their `user.id`, `session.id` and `device.id`. `session.id` was sent as `[Filtered]` because it holds the word `session`; every other attribute is still redacted.

## 0.2.0

Implements SDK spec 1.4.0.

### Behaviour

- Breaking: the key is sent as `Authorization: Bearer <key>` instead of `X-Tasalio-Key`, on `/v1/config` too. Heartbeat pings still carry no key.
- An error's request headers are only `Accept`, `Accept-Language`, `Content-Length`, `Content-Type`, `Host`, `Referer` and `User-Agent`. Every other header is left out, including signature headers such as `Stripe-Signature` and `X-Hub-Signature-256`, which were sent before. With `SendDefaultPii` every header is sent, but one whose name holds `auth`, `token`, `secret`, `key`, `signature`, `cookie` or another sensitive term, or matches `RedactedKeys`, reads `[Filtered]`.
- An error's request URL and a request span's `url.path` are the route template, `/orders/{id}`, or else the path with ids, emails and tokens as `*`. The error's URL no longer carries the scheme and host.
- `Referer`, the `url.full` of `RoundTripper` spans, their `http` breadcrumbs and the URL in a `*url.Error` message lose their userinfo, query and fragment, with the path reduced the same way.

## 0.1.0

First release.
