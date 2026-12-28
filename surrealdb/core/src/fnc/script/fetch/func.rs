//! Contains the actual fetch function.

use std::sync::Arc;

use bytes::Bytes;
use futures::{Stream, StreamExt, stream};
use js::function::Opt;
use js::{Class, Ctx, Exception, Result, Value};
use reqwest::Body as ReqBody;
use reqwest::header::{CONTENT_LENGTH, CONTENT_TYPE, HeaderValue};

use super::classes::Headers;
use crate::expr::logical::EffectSet;
use crate::fnc::script::fetch::body::{Body, BodyData, BodyKind, StreamItem};
use crate::fnc::script::fetch::classes::{
	Request, RequestInit, RequestRedirect, Response, ResponseInit, ResponseType,
};
use crate::fnc::script::fetch::{FetchGuard, RequestError, SyncStream, util};
use crate::fnc::script::modules::surrealdb::query::QueryContext;
use crate::http::HttpClient;

fn guarded_byte_stream<S>(
	inner: S,
	guard: FetchGuard,
) -> impl Stream<Item = StreamItem> + Send + Sync + 'static
where
	S: Stream<Item = std::result::Result<Bytes, reqwest::Error>> + Send + 'static,
{
	let state = (Some(Box::pin(inner)), 0u64, guard);
	let unfolded =
		Box::pin(stream::unfold(state, |(mut inner_opt, mut total, guard)| async move {
			let mut inner = inner_opt.take()?;
			loop {
				match guard.run(inner.next()).await {
					Err(err) => {
						// Drop `inner` immediately so the underlying HTTP stream/socket closes.
						return Some((Err(err), (None, total, guard)));
					}
					Ok(None) => return None,
					Ok(Some(Err(e))) => {
						return Some((
							Err(RequestError::Reqwest(Arc::new(e))),
							(None, total, guard),
						));
					}
					Ok(Some(Ok(chunk))) => {
						if chunk.is_empty() {
							yield_now!();
							continue;
						}
						let next_total = total.saturating_add(chunk.len() as u64);
						if next_total > guard.max_bytes {
							return Some((
								Err(RequestError::ResponseTooLarge {
									actual: None,
									max_bytes: guard.max_bytes,
								}),
								(None, total, guard),
							));
						}
						total = next_total;
						return Some((Ok(chunk), (Some(inner), total, guard)));
					}
				}
			}
		}));
	SyncStream::new(unfolded)
}

#[js::function]
pub async fn fetch<'js>(
	ctx: Ctx<'js>,
	input: Value<'js>,
	init: Opt<RequestInit<'js>>,
) -> Result<Response<'js>> {
	// Create a request from the input.
	let js_req = Request::new(ctx.clone(), input, init)?;

	let url = js_req.url;
	let is_head = js_req.init.method == reqwest::Method::HEAD;

	// Check if the url is allowed to be fetched and capture execution limits.
	let (query_ctx, no_write, guard) = if let Some(query_ctx) = ctx.userdata::<QueryContext<'js>>()
	{
		(
			Arc::clone(query_ctx.context),
			query_ctx.opt.no_write,
			FetchGuard::from_query_context(&query_ctx),
		)
	} else {
		panic!(
			"Trying to fetch a URL but no QueryContext is present. QueryContext is required for checking if the URL is allowed to be fetched."
		)
	};

	guard.check_active().map_err(|e| e.into_js_exception(&ctx))?;

	// A frame that refuses an external write (a LIVE clause, and every other
	// no-write frame) refuses a fetch that sends data out, the way it refuses
	// `http::post`: `fetch` reaches the network through its own client, not the
	// builtin dispatch, so the refusal is applied here. A write method or a
	// request body is a write; a plain GET or HEAD read with no body is left
	// alone, as `http::get` is, so a projection may still enrich itself from the
	// network without a side effect.
	let writes = js_req.init.body.is_some()
		|| !matches!(js_req.init.method, reqwest::Method::GET | reqwest::Method::HEAD);
	let fetch_effects = if writes {
		EffectSet::READS_EXTERNAL.union(EffectSet::WRITES_EXTERNAL)
	} else {
		EffectSet::READS_EXTERNAL
	};
	crate::fnc::script::refuse_builtin_in_frame(no_write, "fetch", fetch_effects)
		.map_err(|e| Exception::throw_message(&ctx, &e.to_string()))?;

	guard
		.run(query_ctx.check_allowed_net(&url))
		.await
		.map_err(|e| e.into_js_exception(&ctx))?
		.map_err(|e| Exception::throw_message(&ctx, &e.to_string()))?;

	// SurrealDB Implementation keeps all javascript parts inside the context::with
	// scope so this unwrap should never panic.
	let headers = js_req.init.headers;
	let headers = headers.borrow();
	let mut headers = headers.inner.clone();

	let client = match js_req.init.request_redirect {
		RequestRedirect::Follow => query_ctx.http_client(),
		RequestRedirect::Error => {
			let cap = query_ctx.get_capabilities();
			Arc::new(
				HttpClient::new_with_redirect_policy(
					cap.allow_net.clone(),
					cap.deny_net.clone(),
					&query_ctx.config.http,
					|attempt| attempt.error("unexpected redirect"),
				)
				.map_err(|e| {
					Exception::throw_internal(
						&ctx,
						&format!("Could not initialize http client: {e}"),
					)
				})?,
			)
		}
		RequestRedirect::Manual => {
			let cap = query_ctx.get_capabilities();
			Arc::new(
				HttpClient::new_with_redirect_policy(
					cap.allow_net.clone(),
					cap.deny_net.clone(),
					&query_ctx.config.http,
					|attempt| attempt.stop(),
				)
				.map_err(|e| {
					Exception::throw_internal(
						&ctx,
						&format!("Could not initialize http client: {e}"),
					)
				})?,
			)
		}
	};

	let mut req_builder = client.request(js_req.init.method, url.clone()).map_err(|e| {
		Exception::throw_internal(&ctx, &format!("Could not initialize http client: {e}"))
	})?;
	// Set the body for the request.
	if let Some(body) = js_req.init.body {
		match body.data.replace(BodyData::Used) {
			BodyData::Stream(x) => {
				let body = ReqBody::wrap_stream(x.into_inner());
				req_builder = req_builder.body(body);
			}
			BodyData::Buffer(x) => {
				let body = ReqBody::from(x.bytes);
				req_builder = req_builder.body(body);
			}
			BodyData::Used => return Err(Exception::throw_type(&ctx, "Body unusable")),
		};
		match body.kind {
			BodyKind::Buffer => {}
			BodyKind::String => {
				headers
					.entry(CONTENT_TYPE)
					.or_insert_with(|| HeaderValue::from_static("text/plain;charset=UTF-8"));
			}
			BodyKind::Blob(mime) => {
				if let Ok(x) = HeaderValue::from_bytes(mime.as_bytes()) {
					// `or_insert_with` matches the spec's "set Content-Type
					// only if absent" rule for Blob bodies. The Blob's MIME
					// is passed through verbatim instead of being round-tripped
					// through the MIME-type grammar the spec requires.
					headers.entry(CONTENT_TYPE).or_insert_with(|| x);
				}
			}
		}
	}

	// Make the request under the active query/script deadline and cancellation.
	let response = guard
		.run(req_builder.headers(headers).send())
		.await
		.map_err(|e| e.into_js_exception(&ctx))?
		.map_err(|e| Exception::throw_type(&ctx, &e.to_string()))?;

	// Reject oversized Content-Length responses immediately before reading any body bytes.
	let status = response.status().as_u16();
	if !is_head && !util::is_null_body_status(status) {
		let declared_len = response.content_length().or_else(|| {
			response.headers().get(CONTENT_LENGTH)?.to_str().ok()?.trim().parse::<u64>().ok()
		});
		if let Some(len) = declared_len
			&& len > guard.max_bytes
		{
			return Err(RequestError::ResponseTooLarge {
				actual: Some(len),
				max_bytes: guard.max_bytes,
			}
			.into_js_exception(&ctx));
		}
	}

	// Extract the headers
	let headers = Headers::from_map(response.headers().clone());
	let headers = Class::instance(ctx, headers)?;
	let init = ResponseInit {
		headers,
		status,
		status_text: response.status().canonical_reason().unwrap_or("").to_owned(),
	};

	// Extract the body, enforcing max_bytes, timeout, and cancellation per chunk.
	let stream = guarded_byte_stream(response.bytes_stream(), guard.clone());
	let body = Body::stream_with_guard(BodyKind::Buffer, stream, guard);
	let response = Response {
		body,
		init,
		url: Some(url),
		r#type: ResponseType::Default,
		was_redirected: false,
	};
	Ok(response)
}
