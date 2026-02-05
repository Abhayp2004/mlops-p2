FROM astrocrpublic.azurecr.io/runtime:3.1-11

RUN pip install apache-airflow-providers-google

RUN pip install apache-airflow-providers-postgres

