use std::sync::mpsc::channel;
use std::thread;

use ui::Aplication;

use ui::logic::{start_logic_thread, try_to_initialize_system};

fn main() -> Result<(), eframe::Error> {
    let (send_state, receive_state) = channel();
    let (send_command, receive_command) = channel();

    /*
    thread::spawn(move || {
        if let Err(e) = try_to_initialize_system(receive_command, send_state) {
            eprintln!("Error initializing system: {}", e);
            std::process::exit(1);
        }
    });
    */

    eframe::run_native(
        "Estado y seguimiento de vuelos", // Window name
        Default::default(),
        Box::new(|cc| 
            Box::new(Aplication::new(
                send_command, 
                receive_state, 
                cc.egui_ctx.clone()
            ))
        ),
    )
}
