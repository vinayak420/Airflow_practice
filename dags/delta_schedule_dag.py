from airflow.sdk import dag, task
from pendulum import datetime, duration
from airflow.timetables.trigger import CronTriggerTimetable, DeltaTriggerTimetable

@dag(
        start_date = datetime(year = 2026, month = 6, day = 1, tz = "Asia/Kolkata"),
        schedule = DeltaTriggerTimetable(duration(days=3)),
        is_paused_upon_creation = False,
        catchup = True
)
def delta_dag():

#defining the tasks
    @task
    def first_task():
        print("This is the first task")

    @task
    def second_task():
        print("This is the second task")    

    @task
    def third_task():
        print("This is the third task")    

#defining task dependencies
    first = first_task()
    second = second_task()
    third = third_task()

    first >> second >> third

#Initialising the dag 
delta_dag()

    
