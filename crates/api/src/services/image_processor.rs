//! Image processing service using ffmpeg for compression.
//!
//! Compresses images to fit within IRYS storage constraints (~100KB).

use tokio::fs;
use tokio::process::Command;
use uuid::Uuid;

/// Error type for image processing operations.
#[derive(Debug, thiserror::Error)]
pub enum ImageProcessorError {
    #[error("Invalid image format: {0}")]
    InvalidFormat(String),

    #[error("Image too large: {0} bytes (max: {1} bytes)")]
    ImageTooLarge(u64, u64),

    #[error("FFmpeg error: {0}")]
    FfmpegError(String),

    #[error("IO error: {0}")]
    IoError(#[from] std::io::Error),
}

/// Supported image formats for token metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImageFormat {
    Jpeg,
    Png,
    Gif,
    WebP,
}

impl ImageFormat {
    /// Detect image format from content type.
    pub fn from_content_type(content_type: &str) -> Option<Self> {
        match content_type.to_lowercase().as_str() {
            "image/jpeg" | "image/jpg" => Some(Self::Jpeg),
            "image/png" => Some(Self::Png),
            "image/gif" => Some(Self::Gif),
            "image/webp" => Some(Self::WebP),
            _ => None,
        }
    }

    /// Get the file extension for this format.
    pub fn extension(&self) -> &'static str {
        match self {
            Self::Jpeg => "jpg",
            Self::Png => "png",
            Self::Gif => "gif",
            Self::WebP => "webp",
        }
    }

    // Note: content_type() intentionally omitted until a caller needs it.
}

/// Image processor service.
pub struct ImageProcessor {
    /// Maximum input image size in bytes (default: 5MB)
    max_input_size: u64,
    /// Target output size in KB (default: 100KB)
    target_size_kb: u32,
    /// Maximum dimension for resizing (default: 800px)
    max_dimension: u32,
    /// Temporary directory for processing
    temp_dir: String,
}

impl Default for ImageProcessor {
    fn default() -> Self {
        Self::new()
    }
}

impl ImageProcessor {
    /// Create a new image processor with default settings.
    pub fn new() -> Self {
        Self {
            max_input_size: 5 * 1024 * 1024, // 5MB
            target_size_kb: 100,             // 100KB target
            max_dimension: 800,              // 800px max
            temp_dir: std::env::temp_dir().to_string_lossy().to_string(),
        }
    }

    /// Create with custom settings from environment variables.
    pub fn from_env() -> Self {
        let max_input_size = std::env::var("IMAGE_MAX_SIZE_BYTES")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(5 * 1024 * 1024);

        let target_size_kb = std::env::var("IMAGE_TARGET_SIZE_KB")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(100);

        let max_dimension = std::env::var("IMAGE_MAX_DIMENSION")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(800);

        Self {
            max_input_size,
            target_size_kb,
            max_dimension,
            temp_dir: std::env::temp_dir().to_string_lossy().to_string(),
        }
    }

    /// Compress an image to fit within the target size.
    ///
    /// # Arguments
    /// * `image_data` - Raw image bytes
    /// * `content_type` - MIME type of the input image
    ///
    /// # Returns
    /// Tuple of (compressed_data, output_content_type)
    pub async fn compress_image(
        &self,
        image_data: &[u8],
        content_type: &str,
    ) -> Result<(Vec<u8>, String), ImageProcessorError> {
        // Validate input size
        let input_size = image_data.len() as u64;
        if input_size > self.max_input_size {
            return Err(ImageProcessorError::ImageTooLarge(
                input_size,
                self.max_input_size,
            ));
        }

        // Validate format
        let format = ImageFormat::from_content_type(content_type)
            .ok_or_else(|| ImageProcessorError::InvalidFormat(content_type.to_string()))?;

        // Generate unique file names
        let id = Uuid::new_v4();
        let input_path = format!(
            "{}/input_{}_{}.{}",
            self.temp_dir,
            id,
            "img",
            format.extension()
        );
        let output_path = format!("{}/output_{}_{}.jpg", self.temp_dir, id, "img");

        // Write input file
        fs::write(&input_path, image_data).await?;

        // Process with ffmpeg
        let result = self.run_ffmpeg(&input_path, &output_path, format).await;

        // Clean up input file (don't care if it fails)
        let _ = fs::remove_file(&input_path).await;

        // Handle ffmpeg result
        result?;

        // Read output and clean up
        let output_data = fs::read(&output_path).await?;
        let _ = fs::remove_file(&output_path).await;

        tracing::info!(
            input_size = input_size,
            output_size = output_data.len(),
            compression_ratio = format!(
                "{:.2}%",
                (1.0 - output_data.len() as f64 / input_size as f64) * 100.0
            ),
            "Image compressed successfully"
        );

        // Always output as JPEG for best compression
        Ok((output_data, "image/jpeg".to_string()))
    }

    /// Run ffmpeg to compress the image.
    async fn run_ffmpeg(
        &self,
        input_path: &str,
        output_path: &str,
        _input_format: ImageFormat,
    ) -> Result<(), ImageProcessorError> {
        // Check if ffmpeg is available
        let ffmpeg_path = std::env::var("FFMPEG_PATH").unwrap_or_else(|_| "ffmpeg".to_string());

        // Build ffmpeg command
        // -i: input file
        // -vf scale: resize maintaining aspect ratio
        // -q:v: JPEG quality (1-31, lower is better, 5-15 is good range)
        // -y: overwrite output
        let scale_filter = format!(
            "scale='min({},iw)':'min({},ih)':force_original_aspect_ratio=decrease",
            self.max_dimension, self.max_dimension
        );

        let output = Command::new(&ffmpeg_path)
            .args([
                "-i",
                input_path,
                "-vf",
                &scale_filter,
                "-q:v",
                "10", // Quality setting (1-31, 10 is good balance)
                "-y", // Overwrite output
                output_path,
            ])
            .output()
            .await
            .map_err(|e| {
                ImageProcessorError::FfmpegError(format!("Failed to execute ffmpeg: {e}"))
            })?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(ImageProcessorError::FfmpegError(format!(
                "ffmpeg failed with status {}: {}",
                output.status, stderr
            )));
        }

        // Check if output is still too large, try with lower quality
        let output_size = fs::metadata(output_path).await?.len();
        let target_bytes = (self.target_size_kb as u64) * 1024;

        if output_size > target_bytes {
            tracing::debug!(
                output_size = output_size,
                target_bytes = target_bytes,
                "Output too large, re-compressing with higher compression"
            );

            // Re-compress with lower quality
            let temp_path = format!("{output_path}.tmp.jpg");
            fs::rename(output_path, &temp_path).await?;

            let output = Command::new(&ffmpeg_path)
                .args([
                    "-i",
                    &temp_path,
                    "-vf",
                    &scale_filter,
                    "-q:v",
                    "20", // Much higher compression
                    "-y",
                    output_path,
                ])
                .output()
                .await
                .map_err(|e| {
                    ImageProcessorError::FfmpegError(format!("Failed to execute ffmpeg: {e}"))
                })?;

            let _ = fs::remove_file(&temp_path).await;

            if !output.status.success() {
                let stderr = String::from_utf8_lossy(&output.stderr);
                return Err(ImageProcessorError::FfmpegError(format!(
                    "ffmpeg re-compression failed: {stderr}"
                )));
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_image_format_from_content_type() {
        assert_eq!(
            ImageFormat::from_content_type("image/jpeg"),
            Some(ImageFormat::Jpeg)
        );
        assert_eq!(
            ImageFormat::from_content_type("image/png"),
            Some(ImageFormat::Png)
        );
        assert_eq!(
            ImageFormat::from_content_type("image/gif"),
            Some(ImageFormat::Gif)
        );
        assert_eq!(
            ImageFormat::from_content_type("image/webp"),
            Some(ImageFormat::WebP)
        );
        assert_eq!(ImageFormat::from_content_type("text/plain"), None);
    }

    #[test]
    fn test_image_format_extension() {
        assert_eq!(ImageFormat::Jpeg.extension(), "jpg");
        assert_eq!(ImageFormat::Png.extension(), "png");
        assert_eq!(ImageFormat::Gif.extension(), "gif");
        assert_eq!(ImageFormat::WebP.extension(), "webp");
    }

    #[test]
    fn test_image_processor_default() {
        let processor = ImageProcessor::new();
        assert_eq!(processor.max_input_size, 5 * 1024 * 1024);
        assert_eq!(processor.target_size_kb, 100);
        assert_eq!(processor.max_dimension, 800);
    }
}
