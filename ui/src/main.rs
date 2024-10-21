use ui::Aplication;
fn main() -> Result<(), eframe::Error> {
    eframe::run_native(
        "Estado y seguimiento de vuelos", // Window name
        Default::default(),
        Box::new(|cc| Box::new(Aplication::new(cc.egui_ctx.clone()))),
    )
}
