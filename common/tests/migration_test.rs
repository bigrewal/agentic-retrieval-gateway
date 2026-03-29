#[cfg(test)]
mod migration_test {
    use sqlx::{PgPool, Row, migrate::Migrator};
    use std::{env, path::Path};

    #[tokio::test]
    async fn test_migrations() -> Result<(), Box<dyn std::error::Error>> {
        let database_url = env::var("DATABASE_URL").unwrap_or_else(|_| {
            "postgres://postgres:dev@localhost:5432/agentic_retrieval".to_string()
        });

        let pool = PgPool::connect(&database_url).await?;

        let migrator = Migrator::new(Path::new("./migrations")).await?;
        migrator.run(&pool).await?;

        sqlx::migrate!("./migrations")
            .run(&pool)
            .await?;

        let row = sqlx::query("INSERT INTO documents (id, filename, content_type, status, raw_path) VALUES ($1, $2, $3, $4, $5) RETURNING id")
            .bind(uuid::Uuid::new_v4())
            .bind("test.txt")
            .bind("text/plain")
            .bind("pending")
            .bind("/path/to/test.txt")
            .fetch_one(&pool)
            .await?;
        let document_id: uuid::Uuid = row.get("id");

        let row = sqlx::query("SELECT filename, content_type, status, raw_path FROM documents WHERE id = $1")
            .bind(document_id)
            .fetch_one(&pool)
            .await?;

        assert_eq!(row.get::<&str, _>("filename"), "test.txt");
        assert_eq!(row.get::<&str, _>("content_type"), "text/plain");
        assert_eq!(row.get::<&str, _>("status"), "pending");
        assert_eq!(row.get::<&str, _>("raw_path"), "/path/to/test.txt");

        Ok(())
    }
}