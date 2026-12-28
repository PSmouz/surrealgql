//! Blob class implementation

use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use js::class::Trace;
use js::prelude::{Coerced, Opt};
use js::{ArrayBuffer, Class, Ctx, Exception, FromJs, JsLifetime, Object, Result, Value};

use crate::exec::memory::Reservation;
use crate::fnc::script::fetch::control_flow_message;
use crate::fnc::script::modules::surrealdb::query::QueryContext;

#[derive(Clone, Copy)]
pub enum EndingType {
	Transparent,
	Native,
}

fn charge_blob_reservation<'js>(
	ctx: &Ctx<'js>,
	reservation: &mut Reservation,
	additional: usize,
) -> Result<()> {
	let _ = reservation.charge(additional);
	if let Err(cf) = reservation.insist_now() {
		return Err(Exception::throw_type(ctx, &control_flow_message(cf)));
	}
	Ok(())
}

fn append_blob_part<'js>(
	ctx: &Ctx<'js>,
	value: Value<'js>,
	ending: EndingType,
	data: &mut BytesMut,
	reservation: &mut Reservation,
) -> Result<()> {
	#[cfg(windows)]
	const LINE_ENDING: &[u8] = b"\r\n";
	#[cfg(not(windows))]
	const LINE_ENDING: &[u8] = b"\n";

	if let Some(object) = value.as_object() {
		if let Some(x) = Class::<Blob>::from_object(object) {
			let borrow = x.borrow();
			charge_blob_reservation(ctx, reservation, borrow.data.len())?;
			data.extend_from_slice(&borrow.data);
			return Ok(());
		}
		if let Some(x) = ArrayBuffer::from_object(object.clone()) {
			// SAFETY: the slice aliases memory owned by the JS engine and is copied
			// into `data` before any JavaScript can run, so it cannot be detached or
			// reallocated while it is borrowed.
			let bytes = unsafe { x.as_bytes() }.ok_or_else(|| {
				Exception::throw_type(ctx, "Tried to construct blob with detached buffer")
			})?;
			charge_blob_reservation(ctx, reservation, bytes.len())?;
			data.extend_from_slice(bytes);
			return Ok(());
		}
	}
	let string = Coerced::<String>::from_js(ctx, value)?.0;
	if let EndingType::Transparent = ending {
		charge_blob_reservation(ctx, reservation, string.len())?;
		data.extend_from_slice(string.as_bytes());
	} else {
		// Converting `\n` to `\r\n` on Windows can at most double the byte count.
		let worst_case = string.len().saturating_mul(LINE_ENDING.len());
		charge_blob_reservation(ctx, reservation, worst_case)?;
		data.reserve(string.len());
		let mut iter = string.as_bytes().iter().copied();
		// replace all line endings with native.
		while let Some(x) = iter.next() {
			if x == b'\r' {
				// \r\n
				if let Some(x) = iter.next() {
					if x != b'\n' {
						data.extend([b'\r', x])
					} else {
						data.extend(LINE_ENDING);
					}
				} else {
					data.extend([b'\r'])
				}
			} else if x == b'\n' {
				// \n
				data.extend(LINE_ENDING);
			} else {
				data.extend([x])
			}
		}
		let _ = reservation.settle(data.len());
	}
	Ok(())
}

// see https://w3c.github.io/FileAPI/#constructorBlob
fn normalize_type(mut ty: String) -> String {
	if ty.contains(|c| !('\u{0020}'..='\u{007E}').contains(&c)) {
		String::new()
	} else {
		ty.make_ascii_lowercase();
		ty
	}
}

/// Derives a Blob's MIME type from a header map's `Content-Type` values.
///
/// Per the Fetch spec the values are combined and normalized as in the Blob
/// constructor; an absent or non-printable value yields an empty type.
pub(super) fn content_type_from_headers(headers: &reqwest::header::HeaderMap) -> String {
	let combined = headers
		.get_all(reqwest::header::CONTENT_TYPE)
		.iter()
		.filter_map(|x| x.to_str().ok())
		.collect::<Vec<_>>()
		.join(", ");
	normalize_type(combined)
}

#[derive(Clone, Trace, JsLifetime)]
#[js::class]
pub struct Blob {
	pub(crate) mime: String,
	#[qjs(skip_trace)]
	pub(crate) data: Bytes,
	#[qjs(skip_trace)]
	pub(crate) reservation: Option<Arc<Reservation>>,
}

#[js::methods]
impl Blob {
	// ------------------------------
	// Constructor
	// ------------------------------

	#[qjs(constructor)]
	pub fn new<'js>(
		ctx: Ctx<'js>,
		parts: Opt<Value<'js>>,
		options: Opt<Object<'js>>,
	) -> Result<Self> {
		let mut r#type = String::new();
		let mut endings = EndingType::Transparent;

		if let Some(obj) = options.into_inner() {
			if let Some(x) = obj.get::<_, Option<Coerced<String>>>("type")? {
				r#type = normalize_type(x.to_string());
			}
			if let Some(Coerced(x)) = obj.get::<_, Option<Coerced<String>>>("endings")? {
				if x == "native" {
					endings = EndingType::Native;
				} else if x != "transparent" {
					return Err(Exception::throw_type(
						&ctx,
						",expected endings to be either 'transparent' or 'native'",
					));
				}
			}
		}

		let has_memory =
			ctx.userdata::<QueryContext<'js>>().and_then(|qctx| qctx.context.memory().cloned());
		let mut reservation = match &has_memory {
			Some(mem) => mem.pinned_reservation(),
			None => Reservation::unbounded(),
		};

		let data = if let Some(parts) = parts.into_inner() {
			let array = parts
				.into_array()
				.ok_or_else(|| Exception::throw_type(&ctx, "Blob parts are not a sequence"))?;

			let mut buffer = BytesMut::new();

			for elem in array.iter::<Value>() {
				let elem = elem?;
				append_blob_part(&ctx, elem, endings, &mut buffer, &mut reservation)?;
			}
			buffer.freeze()
		} else {
			Bytes::new()
		};
		let reservation = if has_memory.is_some() && !data.is_empty() {
			Some(Arc::new(reservation))
		} else {
			None
		};
		Ok(Self {
			mime: r#type,
			data,
			reservation,
		})
	}

	// ------------------------------
	// Instance properties
	// ------------------------------

	#[qjs(get)]
	pub fn size(&self) -> usize {
		self.data.len()
	}

	#[qjs(get, rename = "type")]
	pub fn r#type(&self) -> String {
		self.mime.clone()
	}

	pub fn slice(&self, start: Opt<isize>, end: Opt<isize>, content_type: Opt<String>) -> Blob {
		// Clamp `start` and `end` into `0..=size` with `end >= start` per the
		// W3C File API `slice` algorithm (https://w3c.github.io/FileAPI/#slice-blob).
		let len = self.data.len();
		let start = match start.into_inner() {
			Some(s) if s < 0 => (len as isize).saturating_add(s).max(0) as usize,
			Some(s) => (s as usize).min(len),
			None => 0,
		};
		let end = match end.into_inner() {
			Some(e) if e < 0 => (len as isize).saturating_add(e).max(0) as usize,
			Some(e) => (e as usize).min(len),
			None => len,
		};
		let end = end.max(start);
		let data = self.data.slice(start..end);
		let content_type = match content_type.into_inner() {
			Some(ct) => normalize_type(ct),
			None => String::new(),
		};
		let reservation = if start < end {
			self.reservation.clone()
		} else {
			None
		};
		Blob {
			mime: content_type,
			data,
			reservation,
		}
	}

	pub async fn text(&self) -> Result<String> {
		let text = String::from_utf8(self.data.to_vec())?;
		Ok(text)
	}

	#[qjs(rename = "arrayBuffer")]
	pub async fn array_buffer<'js>(&self, ctx: Ctx<'js>) -> Result<ArrayBuffer<'js>> {
		ArrayBuffer::new(ctx, self.data.to_vec())
	}

	// ------------------------------
	// Instance methods
	// ------------------------------

	// Convert the object to a string
	#[qjs(rename = "toString")]
	pub fn js_to_string(&self) -> String {
		String::from("[object Blob]")
	}
}

#[cfg(test)]
mod test {
	use js::CatchResultExt;
	use js::promise::Promise;

	use crate::fnc::script::fetch::test::create_test_context;

	#[tokio::test]
	async fn basic_blob_use() {
		create_test_context!(ctx => {
			#[cfg(windows)]
			const NATIVE_LINE_ENDING: &str = "\r\n";
			#[cfg(not(windows))]
			const NATIVE_LINE_ENDING: &str = "\n";

			ctx.globals().set("NATIVE_LINE_ENDING",NATIVE_LINE_ENDING).unwrap();
			ctx.eval::<Promise,_>(r#"(async () => {
				let blob = new Blob();
				assert.eq(blob.size,0);
				assert.eq(blob.type,"");

				blob = new Blob(["text"],{type: "some-text"});
				assert.eq(blob.size,4);
				assert.eq(blob.type,"some-text");
				assert.eq(await blob.text(),"text");
				assert.eq(await blob.slice(2,4).text(),"xt");
				assert.eq(await blob.slice(1).text(),"ext");
				assert.eq(await blob.slice(3,1).text(),"");
				assert.eq(await blob.slice(10).text(),"");
				assert.eq(await blob.slice(1,100).text(),"ext");
				assert.eq(await blob.slice(-2).text(),"xt");

				blob = new Blob(["\n\r\n \n\r"],{endings: "transparent"});
				assert.eq(blob.size,6)
					assert.eq(await blob.text(),"\n\r\n \n\r");
				blob = new Blob(["\n\r\n \n\r"],{endings: "native"});
				// \n \r\n and the \n from \n\r are converted.
				// the part of the string which isn't converted is the space and the \r
				assert.eq(await blob.text(),`${NATIVE_LINE_ENDING}${NATIVE_LINE_ENDING} ${NATIVE_LINE_ENDING}\r`);
				assert.eq(blob.size,NATIVE_LINE_ENDING.length*3 + 2)

					assert.mustThrow(() => new Blob("text"));
				assert.mustThrow(() => new Blob(["text"], {endings: "invalid value"}));
			})()
			"#).catch(&ctx).unwrap().into_future::<()>().await.catch(&ctx).unwrap();
		})
		.await
	}
}
