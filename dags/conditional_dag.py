from airflow.sdk import dag, task

@dag
def conditional_dag():

#defining the tasks
    @task
    def extract_task(**kwargs):

        ti = kwargs['ti']
        fetched_data = {"api_data":[1,2,3,4,5],
                        "db_data":[4,5,6,7],
                        "s3_data":[6,7,8,9],
                        "weekend": False}
        ti.xcom_push(key='return_result', value = fetched_data)
        
    @task
    def tranform_task_api(**kwargs):
         ti = kwargs['ti']
         fetched_data = ti.xcom_pull(task_ids = 'extract_task', key = 'return_result')['api_data']
         t_data = fetched_data*2
         t_data_api = [i*10 for i in t_data]
         ti.xcom_push(key='return_result', value = t_data_api)
    
    @task
    def tranform_task_db(**kwargs):
         ti = kwargs['ti']
         fetched_data = ti.xcom_pull(task_ids = 'extract_task', key = 'return_result')['db_data']
         t_data = fetched_data*2
         t_data_db = [i*10 for i in t_data]
         ti.xcom_push(key='return_result', value = t_data_db)

    @task
    def tranform_task_s3(**kwargs):
         ti = kwargs['ti']
         fetched_data = ti.xcom_pull(task_ids = 'extract_task', key = 'return_result')['s3_data']
         t_data = fetched_data*2
         t_data_s3 = [i*10 for i in t_data]
         ti.xcom_push(key='return_result', value = t_data_s3)

    @task.branch
    def branch_task(**kwargs):
        ti = kwargs['ti']
        is_weekend = ti.xcom_pull(task_ids = 'extract_task', key = 'return_result')['weekend']
        if is_weekend is True:
            return "no_load"
        else:
            return "load_task"
    
    @task.bash
    def load_task(**kwargs):
         print("Loading data to destination")
         ti = kwargs['ti']
         api_data = ti.xcom_pull(task_ids = 'tranform_task_api', key = 'return_result')
         db_data = ti.xcom_pull(task_ids = 'tranform_task_db', key = 'return_result')
         s3_data = ti.xcom_pull(task_ids = 'tranform_task_s3', key = 'return_result')

         return f"echo Loaded Data: {api_data}, {db_data}, {s3_data}"
    
    @task.bash
    def no_load_task():
         print("No data to load as it's weekend")
         return "echo No data to load as it's weekend"



#defining task dependencies
    extract = extract_task()
    transform1 = tranform_task_api()
    transform2 = tranform_task_db()
    transform3 = tranform_task_s3()
    load = load_task()
    no_load = no_load_task()

    extract >> [transform1, transform2, transform3] >> branch_task() >> [load, no_load]

#Initialising the dag 
conditional_dag()

    
