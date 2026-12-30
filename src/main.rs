use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    routing::{get, post},
};
use clap::Parser;
use rust_persistent_job_queue::{Job, Queue, QueueError, Work};
use serde::Serialize;
use std::{net::Ipv4Addr, path::PathBuf, time::Duration};
use tokio::{net::TcpListener, task::JoinSet};

#[derive(Parser)]
#[command(about = "Loopback HTTP job queue backed by SQLite")]
struct Args {
    #[arg(long, default_value = "jobs.db")]
    db: PathBuf,
    #[arg(long, default_value_t = 7878)]
    port: u16,
    #[arg(long, default_value_t = 2, value_parser = clap::value_parser!(u8).range(1..=32))]
    workers: u8,
    #[arg(long, default_value_t = 100, value_parser = clap::value_parser!(u32).range(1..=10000))]
    capacity: u32,
}

#[derive(Serialize)]
struct Submitted {
    id: i64,
}

#[tokio::main]
async fn main() -> Result<(), QueueError> {
    let args = Args::parse();
    let queue = Queue::open(&args.db, args.capacity)?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, args.port)).await?;
    let router = Router::new()
        .route("/jobs", post(submit))
        .route("/jobs/{id}", get(status))
        .with_state(queue.clone());
    let mut workers = JoinSet::new();
    for _ in 0..args.workers {
        workers.spawn(worker(queue.clone()));
    }
    println!("Listening on http://{}", listener.local_addr()?);
    tokio::select! {
        result = async { axum::serve(listener, router).await } => result?,
        result = workers.join_next() => {
            result.ok_or("no worker running")???;
            return Err("worker stopped unexpectedly".into());
        }
        result = tokio::signal::ctrl_c() => result?,
    }
    Ok(())
}

async fn worker(queue: Queue) -> Result<(), QueueError> {
    loop {
        if let Some((id, work)) = queue.claim().await? {
            tokio::time::sleep(Duration::from_millis(u64::from(work.delay_ms))).await;
            let value = i64::from(work.value);
            queue.complete(id, value * value).await?;
        } else {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }
}

async fn submit(
    State(queue): State<Queue>,
    Json(work): Json<Work>,
) -> Result<(StatusCode, Json<Submitted>), (StatusCode, &'static str)> {
    if work.delay_ms > 10_000 {
        return Err((
            StatusCode::UNPROCESSABLE_ENTITY,
            "delay_ms must be at most 10000",
        ));
    }
    let id = queue
        .submit(work)
        .await
        .map_err(internal)?
        .ok_or((StatusCode::TOO_MANY_REQUESTS, "queue is full"))?;
    Ok((StatusCode::ACCEPTED, Json(Submitted { id })))
}

async fn status(
    State(queue): State<Queue>,
    Path(id): Path<i64>,
) -> Result<Json<Job>, (StatusCode, &'static str)> {
    queue
        .get(id)
        .await
        .map_err(internal)?
        .map(Json)
        .ok_or((StatusCode::NOT_FOUND, "job not found"))
}

fn internal(error: QueueError) -> (StatusCode, &'static str) {
    eprintln!("{error}");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        "database operation failed",
    )
}
