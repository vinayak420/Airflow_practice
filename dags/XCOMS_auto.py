from airflow.sdk import dag, task

@dag
def xcoms_dag_auto():

#defining the tasks
    @task
    def first_task():
        fetched_data = {"data":[1,2,3,4,5]}
        return fetched_data
        
    @task
    def second_task(data:dict):
         fetched_data = data['data']
         t_data = fetched_data*2
         t_data_dict = {"t_data": t_data}
         return t_data_dict
    
    @task
    def third_task(data:dict):
        load_data = data
        return load_data


    

#defining task dependencies
    first = first_task()
    second = second_task(first)
    third = third_task(second)

    first >> second >> third

#Initialising the dag 
xcoms_dag_auto()

    
