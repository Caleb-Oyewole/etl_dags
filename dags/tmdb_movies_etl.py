"""
ETL DAG for TMDb Popular Movies
Fetches movies with popularity >= 72, cleans data, and loads to database
"""

import os
import requests
import pandas as pd
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
import psycopg2

# Configuration
TMDB_API_KEY = os.getenv('TMDB_API_KEY')
TMDB_BASE_URL = "https://api.themoviedb.org/3"
POPULARITY_THRESHOLD = 72.0

default_args = {
    'owner': 'airflow',
    'start_date': days_ago(1),
    'retries': 1,
}

dag = DAG(
    'tmdb_movies_etl',
    default_args=default_args,
    description='ETL pipeline for TMDb popular movies (popularity >= 72)',
    schedule_interval='@daily',
    catchup=False,
)


def extract_movies(**context):
    """Extract movies from TMDb API"""
    print(f"Extracting movies with popularity >= {POPULARITY_THRESHOLD}...")
    
    all_movies = []
    page = 1
    max_pages = 5  # Limit to first 5 pages to avoid rate limits
    
    while page <= max_pages:
        url = f"{TMDB_BASE_URL}/discover/movie"
        params = {
            'api_key': TMDB_API_KEY,
            'sort_by': 'popularity.desc',
            'page': page,
            'vote_count.gte': 100  # Only movies with at least 100 votes
        }
        
        response = requests.get(url, params=params)
        response.raise_for_status()
        
        data = response.json()
        movies = data.get('results', [])
        
        if not movies:
            break
        
        # Filter by popularity threshold
        filtered = [m for m in movies if m.get('popularity', 0) >= POPULARITY_THRESHOLD]
        all_movies.extend(filtered)
        
        print(f"Page {page}: Found {len(filtered)} movies with popularity >= {POPULARITY_THRESHOLD}")
        page += 1
    
    # Push to XCom for next task
    context['task_instance'].xcom_push(key='movies', value=all_movies)
    print(f"Total extracted: {len(all_movies)} movies")
    return len(all_movies)


def clean_movies(**context):
    """Clean and transform movie data"""
    print("Cleaning and transforming movie data...")
    
    # Get data from previous task
    ti = context['task_instance']
    movies = ti.xcom_pull(key='movies', task_ids='extract_movies')
    
    if not movies:
        print("No movies to clean")
        return 0
    
    # Extract relevant fields and clean
    cleaned_movies = []
    for movie in movies:
        cleaned = {
            'id': movie.get('id'),
            'title': movie.get('title', '').strip(),
            'release_date': movie.get('release_date', ''),
            'popularity': float(movie.get('popularity', 0)),
            'vote_average': float(movie.get('vote_average', 0)),
            'vote_count': int(movie.get('vote_count', 0)),
            'overview': movie.get('overview', '').strip(),
            'genre_ids': movie.get('genre_ids', []),
        }
        
        # Only include movies with valid title and release_date
        if cleaned['title'] and cleaned['release_date']:
            cleaned_movies.append(cleaned)
    
    # Create DataFrame for validation
    df = pd.DataFrame(cleaned_movies)
    
    print(f"Cleaned data shape: {df.shape}")
    print(f"Popularity range: {df['popularity'].min():.2f} - {df['popularity'].max():.2f}")
    
    # Push cleaned data
    ti.xcom_push(key='cleaned_movies', value=cleaned_movies)
    return len(cleaned_movies)


def load_movies(**context):
    """Load movies to PostgreSQL database"""
    print("Loading movies to PostgreSQL database...")

    ti = context['task_instance']
    movies = ti.xcom_pull(key='cleaned_movies', task_ids='clean_movies')

    if not movies:
        print("No movies to load")
        return 0

    # Database connection details
    db_config = {
        'dbname': os.getenv('POSTGRES_DB', 'airflow'),
        'user': os.getenv('POSTGRES_USER', 'user'),
        'password': os.getenv('POSTGRES_PASSWORD', 'password'),
        'host': os.getenv('POSTGRES_HOST', 'postgres'),
        'port': int(os.getenv('POSTGRES_PORT', 5432))
    }

    # Connect to PostgreSQL
    try:
        conn = psycopg2.connect(**db_config)
        cursor = conn.cursor()

        # Ensure table exists
        create_table_query = """
        CREATE TABLE IF NOT EXISTS movies (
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
        """
        cursor.execute(create_table_query)
        conn.commit()

        # Insert data
        insert_query = """
        INSERT INTO movies (movie_id, title, release_date, popularity, vote_average, vote_count, overview, genre_ids)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s);
        """

        for movie in movies:
            cursor.execute(insert_query, (
                movie['id'],
                movie['title'],
                movie['release_date'],
                movie['popularity'],
                movie['vote_average'],
                movie['vote_count'],
                movie['overview'],
                str(movie['genre_ids'])
            ))

        conn.commit()
        print(f"✓ Loaded {len(movies)} movies into the database.")

    except Exception as e:
        print(f"Error loading movies to database: {e}")

    finally:
        if cursor:
            cursor.close()
        if conn:
            conn.close()

    return len(movies)


# Define tasks
extract_task = PythonOperator(
    task_id='extract_movies',
    python_callable=extract_movies,
    dag=dag,
)

clean_task = PythonOperator(
    task_id='clean_movies',
    python_callable=clean_movies,
    dag=dag,
)

load_task = PythonOperator(
    task_id='load_movies',
    python_callable=load_movies,
    dag=dag,
)

# Define dependencies
extract_task >> clean_task >> load_task
