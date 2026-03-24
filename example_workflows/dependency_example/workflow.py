# ./functions.py
from matensemble.pipeline import Pipeline

pipe = Pipeline()


@pipe.job()
def job1():
    return 1


@pipe.job()
def job2(x):
    return x + 1


@pipe.job()
def job3(x):
    return x * 2


# ./run_workflow.py
from functions import pipe, job1, job2, job3

a = job1()
b = job2(a)
c = job3(b)

pipe.submit()
