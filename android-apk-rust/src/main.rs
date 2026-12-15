#[cfg(not(target_os = "android"))]
fn main() -> eframe::Result<()> {
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_inner_size([430.0, 820.0])
            .with_title("CloudChip OS v0.2 (Desktop Preview)"),
        ..Default::default()
    };
    eframe::run_native(
        "CloudChip OS",
        options,
        Box::new(|cc| Ok(Box::new(cloud_chip_os::CloudChipApp::new(cc)))),
    )
}

#[cfg(target_os = "android")]
fn main() {}
