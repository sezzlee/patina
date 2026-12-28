use super::*;

#[tokio::test]
async fn socket_lock_refuses_second_instance_and_live_socket() {
    let directory = TestDirectory::new();
    let path = directory.socket();
    let first = LockedSocket::bind(&path).await.unwrap();
    assert_eq!(fs::metadata(&path).unwrap().mode() & 0o777, 0o660);
    assert!(matches!(
        LockedSocket::bind(&path).await,
        Err(SocketError::Locked)
    ));
    drop(first);

    let live = std::os::unix::net::UnixListener::bind(&path).unwrap();
    assert!(matches!(
        LockedSocket::bind(&path).await,
        Err(SocketError::Live)
    ));
    assert!(live.accept().is_ok());
}

#[tokio::test]
async fn stale_socket_replaced_only_under_lock_and_regular_file_preserved() {
    let directory = TestDirectory::new();
    let path = directory.socket();
    let other_socket = directory.0.join("other.sock");
    let owner = LockedSocket::bind(&other_socket).await.unwrap();
    drop(std::os::unix::net::UnixListener::bind(&path).unwrap());
    let stale = fs::metadata(&path).unwrap().ino();
    assert!(matches!(
        LockedSocket::bind(&path).await,
        Err(SocketError::Locked)
    ));
    assert_eq!(fs::metadata(&path).unwrap().ino(), stale);

    drop(owner);
    let replacement = LockedSocket::bind(&path).await.unwrap();
    assert!(UnixStream::connect(&path).await.is_ok());
    drop(replacement);
    assert!(!path.exists());
    fs::write(&path, b"keep").unwrap();
    assert!(matches!(
        LockedSocket::bind(&path).await,
        Err(SocketError::NotSocket)
    ));
    assert_eq!(fs::read(path).unwrap(), b"keep");
}
