# ETL DAGs - TMDb Movies Pipeline

An Apache Airflow-based ETL (Extract, Transform, Load) pipeline that fetches popular movies from The Movie Database (TMDb) API, cleans the data, and loads it into a PostgreSQL database.

## 🎯 Overview

This project automates the process of:
1. **Extracting** movies with popularity ≥ 72 from the TMDb API
2. **Cleaning** and transforming the raw data
3. **Loading** the processed data into a PostgreSQL database

The pipeline is orchestrated using Apache Airflow and containerized with Docker Compose for easy deployment and scaling.

## 📋 Prerequisites

- **Docker** and **Docker Compose** installed
- **TMDb API Key** (get one for free at [https://www.themoviedb.org/settings/api](https://www.themoviedb.org/settings/api))
- **Git** (optional, for cloning the repository)

## 🚀 Quick Start

### 1. Clone the Repository

```bash
git clone https://github.com/Caleb-Oyewole/etl_dags.git
cd etl_dags
```

### 2. Set Up Environment Variables

Update the `TMDB_API_KEY` in `docker-compose.yml`:

```yaml
TMDB_API_KEY: your_api_key_here
```

### 3. Start the Services

```bash
docker-compose up -d
```

This will start:
- **PostgreSQL** database (port 5432)
- **Airflow Webserver** (port 8080)
- **Airflow Scheduler** (background)

### 4. Access Airflow UI

Open your browser and navigate to: **http://localhost:8080**

Default credentials:
- Username: `airflow`
- Password: `airflow`

### 5. Trigger the DAG

You can trigger the `tmdb_movies_etl` DAG in two ways:

**Via Airflow UI:**
- Go to the DAGs page, find `tmdb_movies_etl`, and click the play button

**Via Command Line:**
```bash
docker-compose exec airflow_scheduler airflow dags trigger tmdb_movies_etl
```

## 📊 Database Setup

### PostgreSQL Connection Details

```
Host: postgres (or localhost from your machine)
Port: 5432
Database: airflow
Username: user
Password: password
```

### Accessing Data with pgAdmin4

1. **Install pgAdmin4** (optional):
   ```bash
   docker pull dpage/pgadmin4
   docker run -d -p 5050:80 \
     -e PGADMIN_DEFAULT_EMAIL=admin@example.com \
     -e PGADMIN_DEFAULT_PASSWORD=admin \
     dpage/pgadmin4
   ```

2. **Connect to PostgreSQL**:
   - Open pgAdmin4 at http://localhost:5050
   - Add a new server with the credentials above
   - Query the `movies` table to see ETL results

### Movies Table Schema

```sql
CREATE TABLE movies (
    id SERIAL PRIMARY KEY,
    movie_id INT NOT NULL,
    title VARCHAR(255) NOT NULL,
    release_date DATE NOT NULL,
    popularity FLOAT NOT NULL,
    vote_average FLOAT NOT NULL,
    vote_count INT NOT NULL,
    overview TEXT,
    genre_ids TEXT
);
```

## 📁 Project Structure

```
etl_dags/
├── dags/
│   └── tmdb_movies_etl.py         # Main ETL DAG
├── data/
│   └── movies_*.csv               # Output data (if saved to CSV)
├── logs/
│   └── airflow/                   # Airflow logs
├── scripts/
│   └── init_db.sql                # Database initialization scripts
├── docker-compose.yml             # Docker Compose configuration
├── webserver_config.py            # Gunicorn configuration
└── README.md                       # This file
```

## 🔄 DAG Workflow

The `tmdb_movies_etl` DAG consists of three tasks:

```
extract_movies → clean_movies → load_movies
```

### Task Details

1. **extract_movies**: Fetches movies from TMDb API with popularity ≥ 72
2. **clean_movies**: Cleans and validates the data
3. **load_movies**: Inserts cleaned data into PostgreSQL

## 🛠️ Troubleshooting

### Issue: `[Errno 11001] getaddrinfo failed`

**Solution**: Ensure PostgreSQL environment variables are set in `docker-compose.yml`:
```yaml
POSTGRES_HOST: postgres
POSTGRES_PORT: 5432
POSTGRES_DB: airflow
POSTGRES_USER: user
POSTGRES_PASSWORD: password
```

Restart containers:
```bash
docker-compose restart
```

### Issue: Airflow Webserver Not Accessible

Check container logs:
```bash
docker-compose logs airflow_webserver
```

### Issue: DAG Not Appearing in Airflow UI

1. Verify the DAG file is in the `dags/` directory
2. Check for syntax errors:
   ```bash
   docker-compose exec airflow_scheduler airflow dags list
   ```
3. Restart the scheduler:
   ```bash
   docker-compose restart airflow_scheduler
   ```

## 🔐 Security Notes

- **Do not commit your TMDb API key** to version control
- Use environment variables or `.env` files for sensitive data
- Keep PostgreSQL credentials secure in production environments

## 📈 Performance Considerations

- The DAG fetches data from up to 5 pages of the TMDb API
- Minimum 100 votes per movie to avoid low-quality entries
- Popularity threshold set to 72.0 for quality filtering
- Database operations use batch inserts for efficiency

## 🤝 Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

## 📄 License

This project is open source and available under the MIT License.

## 📞 Support

For issues or questions:
- Check the [Airflow Documentation](https://airflow.apache.org/)
- Visit the [TMDb API Documentation](https://developers.themoviedb.org/)
- Open an issue on GitHub

---

**Happy Data Engineering! 🎬📊**
