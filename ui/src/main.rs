use std::{process, sync::mpsc::channel, thread};
use ui::{logic::try_to_initialize_system, Aplication};

fn main() -> Result<(), eframe::Error> {
    let (send_state, receive_state) = channel();
    let (send_command, receive_command) = channel();

    thread::spawn(move || {
        if let Err(e) = try_to_initialize_system(receive_command, send_state) {
            eprintln!("Error initializing system: {}", e);
            process::exit(1);
        }
    });

    eframe::run_native(
        "Estado y seguimiento de vuelos",
        Default::default(),
        Box::new(|cc| {
            Box::new(Aplication::new(
                receive_state,
                send_command,
                cc.egui_ctx.clone(),
            ))
        }),
    )
}