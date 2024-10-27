use std::sync::mpsc::channel;
use ui::Aplication;

fn main() -> Result<(), eframe::Error> {
    let (_send_state, receive_state) = channel();

    eframe::run_native(
        "Estado y seguimiento de vuelos", 
        Default::default(),
        Box::new(|cc| 
            Box::new(Aplication::new(
                receive_state, 
                cc.egui_ctx.clone()
            ))
        ),
    )
}