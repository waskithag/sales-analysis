# Superstore sales analysis

## Repository Outline
This repo contain data and analysis of customer behavior of Superstore retail store

1. DAG.py - data ETL
2. DAG_graph.png - prove that the data ETL works
3. GX.ipynb - great expectation notebook for data validation
4. data_raw.csv - raw data
5. data_clean.csv - cleaned data
6. images - folder that contain plot made using kibana 

## Problem Background
Seeing that retail competition getting more fiercer as the year goes on,we will try to analyze the customer behavior from the sales data ranged from 2014-2017

## Project Output
Get info of customer behavior and product that give most profit

## Data
dataset url :https://www.kaggle.com/datasets/vivek468/superstore-dataset-final  
The dataset is superstore sales ranged from 2014-2017


## Method
- Data will be feed into postgresql, then fetched, cleaned, and posted to ElasticSearch to be analyzed with kibana
- Making a dashboard with cleaned data on Tableau

## Stacks
- Python
- Apache Airflow
- Elastic Search
- Kibana
- Tableau