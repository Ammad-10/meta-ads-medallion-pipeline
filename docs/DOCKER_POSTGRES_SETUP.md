# 🐘 Docker Postgres: Automatic Schema Setup

To ensure the Gold layer is perfectly configured when you start the Docker container, you can use Postgres's automatic initialization feature.

### **The Setup**
Postgres Docker images automatically execute any `.sql` or `.sh` script placed in the `/docker-entrypoint-initdb.d/` directory during the **first** startup.

### **How to implement this:**

1.  **Locate the SQL File**: Find `init_gold_schema.sql` in this bundle.
2.  **Update `docker-compose.yml`**: Add a volume mapping to the `postgres` service to mount this file.

```yaml
  postgres:
    image: postgres:16
    container_name: postgres
    environment:
      - POSTGRES_DB=meta_ads_gold
      - POSTGRES_USER=pipeline_user
      - POSTGRES_PASSWORD=pipeline_pass
    volumes:
      - ./init_gold_schema.sql:/docker-entrypoint-initdb.d/init_gold_schema.sql  # <--- ADD THIS LINE
    ports:
      - "5434:5432"
```

3.  **Restart the Environment**:
    If you have already started the container, you must remove the volume to trigger the initialization again:
    ```bash
    docker compose down -v
    docker compose up -d
    ```

### **What this does:**
- Creates the `gold` schema.
- Creates all dimension tables (`dim_ad`, `dim_campaign`, etc.) with correct data types.
- Creates all fact tables (`fact_ad_daily_performance`, etc.) with all conversion metrics (leads, purchases, video views).
- Sets up primary keys, foreign keys, and sequences automatically.

This ensures that every developer on your team starts with the exact same database structure required by the ETL scripts.
