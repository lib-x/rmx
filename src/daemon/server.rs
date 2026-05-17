use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};

use crate::backend::{InProcessBackend, SessionBackend};
use crate::daemon::protocol::{DaemonRequest, DaemonResponse, DaemonStreamMessage};
use crate::store::{FileStore, SessionStore};
use crate::{RmxError, RmxResult};

pub async fn serve(store: FileStore) -> RmxResult<()> {
    let socket_path = store.daemon_socket_path();
    if socket_path.exists() {
        let _ = tokio::fs::remove_file(&socket_path).await;
    }

    let listener = UnixListener::bind(&socket_path)?;
    let backend = InProcessBackend::new(store);

    loop {
        let (stream, _) = listener.accept().await?;
        let backend = backend.clone();
        tokio::spawn(async move {
            let _ = handle_connection(stream, backend).await;
        });
    }
}

async fn handle_connection<S>(stream: UnixStream, backend: InProcessBackend<S>) -> RmxResult<()>
where
    S: SessionStore,
{
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    let n = reader.read_line(&mut line).await?;
    if n == 0 {
        return Ok(());
    }

    let request = serde_json::from_str::<DaemonRequest>(&line)
        .map_err(|err| RmxError::Backend(err.to_string()))?;
    let mut stream = reader.into_inner();

    if let DaemonRequest::Subscribe { id } = request {
        let response = backend.get(id).await;
        match response {
            Ok(session) => {
                let mut events = session.subscribe().await?;
                write_stream_message(&mut stream, &DaemonStreamMessage::Ready).await?;
                while let Ok(event) = events.recv().await {
                    write_stream_message(&mut stream, &DaemonStreamMessage::Event(event)).await?;
                }
            }
            Err(err) => {
                write_stream_message(
                    &mut stream,
                    &DaemonStreamMessage::Error {
                        message: err.to_string(),
                    },
                )
                .await?;
            }
        }
        return Ok(());
    }

    let response = dispatch_request(request, &backend).await;
    write_response(&mut stream, &response).await
}

async fn dispatch_request<S>(
    request: DaemonRequest,
    backend: &InProcessBackend<S>,
) -> DaemonResponse
where
    S: SessionStore,
{
    match request {
        DaemonRequest::GetOrCreate { id, options } => {
            match backend.get_or_create(id, options).await {
                Ok(_) => DaemonResponse::Ok,
                Err(err) => error_response(&err),
            }
        }
        DaemonRequest::Get { id } => match backend.get(id).await {
            Ok(_) => DaemonResponse::Ok,
            Err(err) => error_response(&err),
        },
        DaemonRequest::List => match backend.list().await {
            Ok(sessions) => DaemonResponse::Sessions { sessions },
            Err(err) => error_response(&err),
        },
        DaemonRequest::WriteInput { id, bytes } => match backend.get(id).await {
            Ok(session) => match session.write_input(bytes).await {
                Ok(()) => DaemonResponse::Ok,
                Err(err) => error_response(&err),
            },
            Err(err) => error_response(&err),
        },
        DaemonRequest::Resize { id, rows, cols } => match backend.get(id).await {
            Ok(session) => match session.resize(rows, cols).await {
                Ok(()) => DaemonResponse::Ok,
                Err(err) => error_response(&err),
            },
            Err(err) => error_response(&err),
        },
        DaemonRequest::History { id } => match backend.get(id).await {
            Ok(session) => match session.history().await {
                Ok(snapshot) => DaemonResponse::History { snapshot },
                Err(err) => error_response(&err),
            },
            Err(err) => error_response(&err),
        },
        DaemonRequest::Run { id, options } => match backend.get(id).await {
            Ok(session) => match session.run(options).await {
                Ok(handle) => match handle.wait().await {
                    Ok(status) => DaemonResponse::TaskStatus { status },
                    Err(err) => error_response(&err),
                },
                Err(err) => error_response(&err),
            },
            Err(err) => error_response(&err),
        },
        DaemonRequest::WaitTask { .. } => DaemonResponse::Error {
            message: "daemon task handles are completed by Run".to_string(),
        },
        DaemonRequest::Interrupt { id } => match backend.get(id).await {
            Ok(session) => match session.interrupt().await {
                Ok(()) => DaemonResponse::Ok,
                Err(err) => error_response(&err),
            },
            Err(err) => error_response(&err),
        },
        DaemonRequest::Close { id } => match backend.close(id).await {
            Ok(()) => DaemonResponse::Ok,
            Err(err) => error_response(&err),
        },
        DaemonRequest::Subscribe { .. } => unreachable!("subscribe handled before dispatch"),
    }
}

fn error_response(err: &RmxError) -> DaemonResponse {
    DaemonResponse::Error {
        message: err.to_string(),
    }
}

async fn write_response(stream: &mut UnixStream, response: &DaemonResponse) -> RmxResult<()> {
    let line = serde_json::to_string(response).map_err(|err| RmxError::Backend(err.to_string()))?;
    stream.write_all(line.as_bytes()).await?;
    stream.write_all(b"\n").await?;
    Ok(())
}

async fn write_stream_message(
    stream: &mut UnixStream,
    message: &DaemonStreamMessage,
) -> RmxResult<()> {
    let line = serde_json::to_string(message).map_err(|err| RmxError::Backend(err.to_string()))?;
    stream.write_all(line.as_bytes()).await?;
    stream.write_all(b"\n").await?;
    Ok(())
}
