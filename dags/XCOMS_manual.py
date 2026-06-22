from airflow.sdk import dag, task

@dag
def xcoms_dag_manual():

#defining the tasks
    @task
    def first_task(**kwargs):

        ti = kwargs['ti']
        fetched_data = {"data":[1,2,3,4,5]}
        ti.xcom_push(key='return_result', value = fetched_data)
        
    @task
    def second_task(**kwargs):
         ti = kwargs['ti']
         fetched_data = ti.xcom_pull(task_ids = 'first_task', key = 'return_result')['data']
         t_data = fetched_data*2
         t_data_dict = {"t_data": t_data}
         ti.xcom_push(key='return_result', value = t_data_dict)
    
    @task
    def third_task(**kwargs):
        ti = kwargs['ti']
        load_data = ti.xcom_pull(task_ids = 'second_task', key = 'return_result')
        return load_data


    

#defining task dependencies
    first = first_task()
    second = second_task()
    third = third_task()

    first >> second >> third

#Initialising the dag 
xcoms_dag_manual()

    
