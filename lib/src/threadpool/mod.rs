//! A thread pool implementation to manage task concurrency.
use std::{
    sync::{
        mpsc::{self, Receiver, RecvError},
        Arc, Mutex,
    },
    thread::{self, JoinHandle},
};

// Define a `Job` type as a trait object that is safe to share across threads
type Job = Box<dyn FnOnce() + Send + 'static>;

/// A simple thread pool implementation to manage and execute tasks concurrently.
/// The `ThreadPool` struct manages a pool of worker threads that can execute jobs sent through
/// a channel. It consists of a vector of `Worker` instances and an optional sender to dispatch jobs.
pub struct ThreadPool {
    workers: Vec<Worker>,
    sender: Option<mpsc::Sender<Job>>,
}

impl ThreadPool {
    /// Creates a new `ThreadPool` with a specified number of threads.
    /// # Panics
    /// Panics if `size` is zero.
    pub fn new(size: usize) -> ThreadPool {
        assert!(size > 0);

        let (sender, receiver) = mpsc::channel();
        let receiver: Arc<Mutex<Receiver<Box<dyn FnOnce() + Send>>>> =
            Arc::new(Mutex::new(receiver));

        let mut workers: Vec<Worker> = Vec::with_capacity(size);

        for id in 0..size {
            workers.push(Worker::new(id, Arc::clone(&receiver)));
        }

        ThreadPool {
            workers,
            sender: Some(sender),
        }
    }

    /// Executes a task on the thread pool by sending it to one of the available threads.
    pub fn execute<F>(&self, f: F) -> Result<(), String>
    where
        F: FnOnce() + Send + 'static,
    {
        if let Some(sender) = &self.sender {
            sender
                .send(Box::new(f))
                .map_err(|e| format!("Failed to send the task: {}", e))?;
        }

        Ok(())
    }
}

impl Drop for ThreadPool {
    fn drop(&mut self) {
        drop(self.sender.take());

        for worker in &mut self.workers {
            if let Some(thread) = worker.thread.take() {
                if let Err(e) = thread.join() {
                    eprintln!("Worker thread panicked: {:?}", e);
                }
            }
        }
    }
}

struct Worker {
    thread: Option<thread::JoinHandle<()>>,
}

impl Worker {
    /// Creates a new worker with a thread that waits for tasks.
    fn new(id: usize, receiver: Arc<Mutex<mpsc::Receiver<Job>>>) -> Worker {
        let thread: JoinHandle<()> = thread::spawn(move || loop {
            let job: Result<Box<dyn FnOnce() + Send>, RecvError> = match receiver.lock() {
                Ok(receiver_guard) => receiver_guard.recv(),
                Err(e) => {
                    println!("Worker {} failed to acquire lock: {:?}", id, e);
                    break;
                }
            };

            match job {
                Ok(job) => {
                    println!("Worker {} got a job; executing.", id);
                    job();
                }
                Err(_) => {
                    println!("Worker {} disconnected; shutting down.", id);
                    break;
                }
            }
        });

        Worker {
            thread: Some(thread),
        }
    }
}
