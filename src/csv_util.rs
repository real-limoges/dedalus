//! CSV file names (`nodes.csv`, ...), shared by extraction, analytics and load.

use anyhow::{Result, bail};
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CsvType {
    Nodes,
    Edges,
    Categories,
    ArticleCategories,
    ImageNodes,
    ArticleImages,
    ExternalLinkNodes,
    ArticleExternalLinks,
}

impl CsvType {
    /// In load order.
    pub const ALL: &[Self] = &[
        Self::Nodes,
        Self::Edges,
        Self::Categories,
        Self::ArticleCategories,
        Self::ImageNodes,
        Self::ArticleImages,
        Self::ExternalLinkNodes,
        Self::ArticleExternalLinks,
    ];

    pub fn base_name(self) -> &'static str {
        match self {
            Self::Nodes => "nodes",
            Self::Edges => "edges",
            Self::Categories => "categories",
            Self::ArticleCategories => "article_categories",
            Self::ImageNodes => "image_nodes",
            Self::ArticleImages => "article_images",
            Self::ExternalLinkNodes => "external_link_nodes",
            Self::ArticleExternalLinks => "article_external_links",
        }
    }

    pub fn header(self) -> [&'static str; 3] {
        match self {
            Self::Nodes => ["id:ID", "title", ":LABEL"],
            Self::Edges => [":START_ID", ":END_ID", ":TYPE"],
            Self::Categories => ["id:ID(Category)", "name", ":LABEL"],
            Self::ArticleCategories => [":START_ID", ":END_ID(Category)", ":TYPE"],
            Self::ImageNodes => ["id:ID(Image)", "filename", ":LABEL"],
            Self::ArticleImages => [":START_ID", ":END_ID(Image)", ":TYPE"],
            Self::ExternalLinkNodes => ["id:ID(ExternalLink)", "url", ":LABEL"],
            Self::ArticleExternalLinks => [":START_ID", ":END_ID(ExternalLink)", ":TYPE"],
        }
    }

    pub fn file_name(self) -> String {
        format!("{}.csv", self.base_name())
    }
}

/// Analytics and load both start here.
pub fn require_csvs(output_dir: &str) -> Result<()> {
    let nodes = Path::new(output_dir).join(CsvType::Nodes.file_name());
    if !nodes.is_file() {
        bail!(
            "No {} found; run 'dedalus extract -o {output_dir}' first.",
            nodes.display()
        );
    }
    Ok(())
}
