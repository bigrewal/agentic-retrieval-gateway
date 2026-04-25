use tonic::{Request, Status};

pub fn intercept(req: Request<()>) -> Result<Request<()>, Status> {
    let _auth_header = req.metadata().get("authorization")
    .ok_or( Status::unauthenticated("Missing authorization header"))?;

    Ok(req)
}
