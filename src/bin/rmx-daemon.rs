#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let flag = args.next().ok_or("expected --store")?;
    if flag != "--store" {
        return Err("expected --store".into());
    }
    let root = args.next().ok_or("expected store root")?;
    let store = rmx::FileStore::new(root)?;
    rmx::daemon::serve(store).await?;
    Ok(())
}
