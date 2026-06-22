from airflow.sdk import dag, task
from airflow.operators.bash import BashOperator


@dag
def bash_dag():

    @task.bash
    def bash_task_modern():
        return "echo https://airflow.apache.org/"
    
    bash_task_old = BashOperator(
        task_id = 'bash_task_old',
        bash_command = 'echo https://airflow.apache.org/'

    )

    @task
    def first_task():
        print("This is the first task")


    bash_task_modern() >> bash_task_old >> first_task()


bash_dag()

