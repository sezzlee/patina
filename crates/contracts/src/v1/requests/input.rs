use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};

use super::{InvalidField, present, valid_host, valid_text};

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RunInput {
    Text {
        #[cfg_attr(feature = "openapi", schema(min_length = 1))]
        text: String,
        #[serde(
            default,
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
        #[cfg_attr(
            feature = "openapi",
            schema(nullable = false, min_items = 1, max_items = 16)
        )]
        images: Option<Vec<Image>>,
    },
}

impl RunInput {
    pub(in crate::v1) fn validate(&self) -> Result<(), InvalidField> {
        let Self::Text { text, images } = self;
        if !valid_text(text, 200_000) {
            return Err(InvalidField("input.text"));
        }
        if let Some(images) = images {
            if !(1..=16).contains(&images.len()) {
                return Err(InvalidField("input.images"));
            }
            let bytes = images
                .iter()
                .map(Image::decoded_size)
                .sum::<Option<usize>>();
            if bytes.is_none_or(|size| size > 10 * 1024 * 1024) {
                return Err(InvalidField("input.images"));
            }
        }
        Ok(())
    }

    #[must_use]
    pub fn has_images(&self) -> bool {
        let Self::Text { images, .. } = self;
        images.is_some()
    }
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(untagged)]
pub enum Image {
    Inline(InlineImage),
    Url(UrlImage),
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "lowercase")]
pub enum ImageDetail {
    Low,
    High,
    Auto,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct InlineImage {
    media_type: ImageMediaType,
    #[cfg_attr(
        feature = "openapi",
        schema(min_length = 1, content_encoding = "base64")
    )]
    data: String,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    detail: Option<ImageDetail>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct UrlImage {
    #[cfg_attr(feature = "openapi", schema(format = "uri", pattern = "^https://"))]
    url: String,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    detail: Option<ImageDetail>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
enum ImageMediaType {
    #[serde(rename = "image/png")]
    Png,
    #[serde(rename = "image/jpeg")]
    Jpeg,
    #[serde(rename = "image/webp")]
    Webp,
    #[serde(rename = "image/gif")]
    Gif,
}

impl Image {
    fn decoded_size(&self) -> Option<usize> {
        match self {
            Self::Inline(image) => image.decoded_size(),
            Self::Url(image) => valid_image_url(&image.url).then_some(0),
        }
    }
}

fn valid_image_url(value: &str) -> bool {
    let Some(authority) = value
        .strip_prefix("https://")
        .and_then(|rest| rest.split(['/', '?', '#']).next())
    else {
        return false;
    };
    if authority.is_empty()
        || authority.contains('@')
        || value
            .bytes()
            .any(|byte| byte.is_ascii_control() || matches!(byte, b' ' | b'\\'))
    {
        return false;
    }
    let Ok(url) = url::Url::parse(value) else {
        return false;
    };
    let Some(url::Host::Domain(host)) = url.host() else {
        return false;
    };
    let host = host.trim_end_matches('.');
    valid_host(host)
        && ![
            "localhost",
            "local",
            "localdomain",
            "internal",
            "intranet",
            "lan",
            "home",
            "corp",
            "test",
            "invalid",
            "example",
            "onion",
            "alt",
            "arpa",
        ]
        .iter()
        .any(|suffix| host.rsplit('.').next() == Some(*suffix))
}

impl InlineImage {
    fn decoded_size(&self) -> Option<usize> {
        const MAX: usize = 5 * 1024 * 1024;
        if self.data.len() > MAX.div_ceil(3) * 4 {
            return None;
        }
        let bytes = STANDARD.decode(&self.data).ok()?;
        let signature = match self.media_type {
            ImageMediaType::Png => bytes.starts_with(b"\x89PNG\r\n\x1a\n"),
            ImageMediaType::Jpeg => bytes.starts_with(b"\xff\xd8\xff"),
            ImageMediaType::Webp => bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP"),
            ImageMediaType::Gif => bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a"),
        };
        (signature && bytes.len() <= MAX).then_some(bytes.len())
    }
}
