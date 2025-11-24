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
    """Load movies to CSV (or database)"""
    print("Loading movies to storage...")
    
    ti = context['task_instance']
    movies = ti.xcom_pull(key='cleaned_movies', task_ids='clean_movies')
    
    if not movies:
        print("No movies to load")
        return 0
    
    # Create DataFrame
    df = pd.DataFrame(movies)
    
    # Save to CSV in data directory
    output_dir = '/opt/airflow/data'
    os.makedirs(output_dir, exist_ok=True)
    
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    output_file = f"{output_dir}/movies_{timestamp}.csv"
    
    df.to_csv(output_file, index=False)
    print(f"✓ Saved {len(df)} movies to {output_file}")
    
    # Print summary
    print(f"\nData Summary:")
    print(f"  Total movies: {len(df)}")
    print(f"  Avg popularity: {df['popularity'].mean():.2f}")
    print(f"  Avg rating: {df['vote_average'].mean():.2f}/10")
    print(f"  Date range: {df['release_date'].min()} to {df['release_date'].max()}")
    
    return len(df)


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
