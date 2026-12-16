
# Batch 16 - Pharma CSV Loader

## Project Overview
This project automates the ingestion of hospital pharmacy
order data from CSV files into a PostgreSQL database.

## Key Features
- CSV file size and schema validation
- Data cleansing using Pandas
- Missing value handling and deduplication
- Financial net amount calculation
- PostgreSQL database insertion
- Audit logging
- File archiving and rejection
- Git and GitHub version control

## Technologies Used
- Python 3.12
- Pandas
- SQLAlchemy
- PostgreSQL
- Psycopg2
- Git and GitHub

## Project Structure
- config: Database configuration
- data: Incoming, archived and rejected CSV files
- sql: Database table creation scripts
- src: Main Python application
- logs: Execution logs

## Execution
Run the following command:

python src/csv_to_db_loader.py
