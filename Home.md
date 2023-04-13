import requests
import time
import json
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.utils.dates import days_ago
from datetime import timedelta

http_base_url = 'https://dataglow-search.aws.ocean.g.apple.com/dataglow/v1'

default_args = {
    'owner': 'canary_AF',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email': ['aiml-dpi-batch-notify@group.apple.com'],
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1)
}

def post_dataglow_job():
    url = f"""{http_base_url}/job"""
    headers = {'Content-Type': 'text/yaml'}
    auth = ('username', 'password')
    current_str = time.strftime("%Y%m%d%H%M%S", time.localtime())
    job_name = f"canery-test-{current_str}"
    yaml_str = f"""
apiVersion: apple.com/v1alpha1
kind: DataglowJob
metadata:
  labels:
    app: dataglow-wordcount-xxli
    user-apple-connect: yu_j_zhou
    queue: dataglow
  name: {job_name}
  namespace: null
  creationTimestamp: null
spec:
  controllerPodTemplate:
    metadata:
      annotations:
        cluster-autoscaler.kubernetes.io/safe-to-evict: "true"
        prometheus.io/instance: default
        prometheus.io/port: "8081"
        prometheus.io/scrape: "true"
      labels:
        app: dataglow-wordcount-xxli
        user-apple-connect: yu_j_zhou
      name: dataglow-wordcount-xxli
    spec:
      affinity:
        nodeAffinity:
          requiredDuringSchedulingIgnoredDuringExecution:
            nodeSelectorTerms:
              - matchExpressions:
                  - key: nodepool
                    operator: In
                    values:
                      - compute_spot
      containers:
        - args:
            - -dataglow-max-inputs-per-task=512
            - -dataglow-worker-timeout=20s
            - -dataglow-enable-metrics=true
            - -input=s3://aiml-searchprod-permanent/tianqi_tong/random-text.txt
            - -output=s3://aiml-searchprod-ttl-1d/:HASH256:/users/tianqi_tong/testing/dataglow-wordcount
            - -metrics-output=s3://aiml-searchprod-ttl-1d/users/tianqi_tong/testing/dataglow-wordcount/metrics.zio
            - -dataglow-run-mode=controller
          env:
            - name: KUBERNETES_NAMESPACE
              valueFrom:
                fieldRef:
                  fieldPath: metadata.namespace
            - name: CPU_REQUEST
              valueFrom:
                resourceFieldRef:
                  divisor: 1m
                  resource: requests.cpu
            - name: CPU_LIMIT
              valueFrom:
                resourceFieldRef:
                  divisor: 1m
                  resource: limits.cpu
            - name: MEM_REQUEST
              valueFrom:
                resourceFieldRef:
                  divisor: "1"
                  resource: requests.memory
            - name: MEM_LIMIT
              valueFrom:
                resourceFieldRef:
                  divisor: "1"
                  resource: limits.memory
            - name: APP_NAME
              value: dataglow-wordcount-xxli
            - name: POD_NAME
              valueFrom:
                fieldRef:
                  fieldPath: metadata.name
            - name: NODE_NAME
              valueFrom:
                fieldRef:
                  fieldPath: spec.nodeName
            - name: USER_APPLE_CONNECT
              value: tianqi_tong
            - name: USER_EMAIL
              value: tianqi_tong@apple.com
            - name: JAEGER_AGENT_HOST
              valueFrom:
                fieldRef:
                  fieldPath: status.hostIP
            - name: JOB_NAME
              valueFrom:
                fieldRef:
                  fieldPath: metadata.labels['job-name']
          image: docker.apple.com/xxli/dataglow-wordcount:xxli-latest
          imagePullPolicy: Always
          name: dataglow-wordcount-xxli
          ports:
            - containerPort: 8081
          resources:
            requests:
              cpu: "0.1"
              ephemeral-storage: 32Mi
              memory: 1Gi
      enableServiceLinks: false
      restartPolicy: OnFailure
      serviceAccountName: workflow
      tolerations:
        - effect: NoSchedule
          key: compute_spot
          operator: Equal
          value: "true"
  workerTemplates:
    - templateName: dataglow/template-default
      metadata:
        annotations:
          strategy.spinnaker.io/recreate: "true"
        labels:
          app: dataglow-wordcount-xxli
          user-apple-connect: tianqi_tong
        name: dataglow-wordcount-xxli
        namespace: playground
      spec:
        backoffLimit: 4
        completions: 4
        parallelism: 4
        template:
          metadata:
            annotations:
              cluster-autoscaler.kubernetes.io/safe-to-evict: "true"
              prometheus.io/instance: default
              prometheus.io/port: "8081"
              prometheus.io/scrape: "true"
            labels:
              app: dataglow-wordcount-xxli
              user-apple-connect: tianqi_tong
            name: dataglow-wordcount-xxli
          spec:
            affinity:
              nodeAffinity:
                requiredDuringSchedulingIgnoredDuringExecution:
                  nodeSelectorTerms:
                    - matchExpressions:
                        - key: nodepool
                          operator: In
                          values:
                            - compute_spot
            containers:
              - args:
                  - -dataglow-max-inputs-per-task=512
                  - -dataglow-worker-timeout=20s
                  - -dataglow-enable-metrics=true
                  - -input=s3://aiml-searchprod-permanent/tianqi_tong/random-text.txt
                  - -output=s3://aiml-searchprod-ttl-1d/:HASH256:/users/tianqi_tong/testing/dataglow-wordcount
                  - -metrics-output=s3://aiml-searchprod-ttl-1d/users/tianqi_tong/testing/dataglow-wordcount/metrics.zio
                env:
                  - name: KUBERNETES_NAMESPACE
                    valueFrom:
                      fieldRef:
                        fieldPath: metadata.namespace
                  - name: CPU_REQUEST
                    valueFrom:
                      resourceFieldRef:
                        divisor: 1m
                        resource: requests.cpu
                  - name: CPU_LIMIT
                    valueFrom:
                      resourceFieldRef:
                        divisor: 1m
                        resource: limits.cpu
                  - name: MEM_REQUEST
                    valueFrom:
                      resourceFieldRef:
                        divisor: "1"
                        resource: requests.memory
                  - name: MEM_LIMIT
                    valueFrom:
                      resourceFieldRef:
                        divisor: "1"
                        resource: limits.memory
                  - name: APP_NAME
                    value: dataglow-wordcount-xxli
                  - name: POD_NAME
                    valueFrom:
                      fieldRef:
                        fieldPath: metadata.name
                  - name: NODE_NAME
                    valueFrom:
                      fieldRef:
                        fieldPath: spec.nodeName
                  - name: USER_APPLE_CONNECT
                    value: tianqi_tong
                  - name: USER_EMAIL
                    value: tianqi_tong@apple.com
                  - name: JAEGER_AGENT_HOST
                    valueFrom:
                      fieldRef:
                        fieldPath: status.hostIP
                  - name: JOB_NAME
                    valueFrom:
                      fieldRef:
                        fieldPath: metadata.labels['job-name']
                image: docker.apple.com/xxli/dataglow-wordcount:xxli-latest
                imagePullPolicy: Always
                name: dataglow-wordcount-xxli
                ports:
                  - containerPort: 8081
                resources:
                  limits:
                    cpu: "4"
                    memory: 4Gi
                  requests:
                    cpu: "3"
                    memory: 3Gi
            enableServiceLinks: false
            restartPolicy: OnFailure
            serviceAccountName: workflow
            tolerations:
              - effect: NoSchedule
                key: compute_spot
                operator: Equal
                value: "true"
        ttlSecondsAfterFinished: 1209600
    - templateName: dataglow/template-sorter
      metadata:
        annotations:
          strategy.spinnaker.io/recreate: "true"
        labels:
          app: dataglow-wordcount-xxli
          user-apple-connect: tianqi_tong
        name: dataglow-wordcount-xxli
        namespace: playground
      spec:
        backoffLimit: 4
        completions: 4
        parallelism: 4
        template:
          metadata:
            annotations:
              cluster-autoscaler.kubernetes.io/safe-to-evict: "true"
              prometheus.io/instance: default
              prometheus.io/port: "8081"
              prometheus.io/scrape: "true"
            labels:
              app: dataglow-wordcount-xxli
              user-apple-connect: tianqi_tong
            name: dataglow-wordcount-xxli
          spec:
            affinity:
              nodeAffinity:
                requiredDuringSchedulingIgnoredDuringExecution:
                  nodeSelectorTerms:
                    - matchExpressions:
                        - key: nodepool
                          operator: In
                          values:
                            - compute_ssd_spot
            containers:
              - args:
                  - -dataglow-max-inputs-per-task=512
                  - -dataglow-worker-timeout=20s
                  - -dataglow-enable-metrics=true
                  - -input=s3://aiml-searchprod-permanent/tianqi_tong/random-text.txt
                  - -output=s3://aiml-searchprod-ttl-1d/:HASH256:/users/tianqi_tong/testing/dataglow-wordcount
                  - -metrics-output=s3://aiml-searchprod-ttl-1d/users/tianqi_tong/testing/dataglow-wordcount/metrics.zio
                env:
                  - name: KUBERNETES_NAMESPACE
                    valueFrom:
                      fieldRef:
                        fieldPath: metadata.namespace
                  - name: CPU_REQUEST
                    valueFrom:
                      resourceFieldRef:
                        divisor: 1m
                        resource: requests.cpu
                  - name: CPU_LIMIT
                    valueFrom:
                      resourceFieldRef:
                        divisor: 1m
                        resource: limits.cpu
                  - name: MEM_REQUEST
                    valueFrom:
                      resourceFieldRef:
                        divisor: "1"
                        resource: requests.memory
                  - name: MEM_LIMIT
                    valueFrom:
                      resourceFieldRef:
                        divisor: "1"
                        resource: limits.memory
                  - name: APP_NAME
                    value: dataglow-wordcount-xxli
                  - name: POD_NAME
                    valueFrom:
                      fieldRef:
                        fieldPath: metadata.name
                  - name: NODE_NAME
                    valueFrom:
                      fieldRef:
                        fieldPath: spec.nodeName
                  - name: USER_APPLE_CONNECT
                    value: tianqi_tong
                  - name: USER_EMAIL
                    value: tianqi_tong@apple.com
                  - name: JAEGER_AGENT_HOST
                    valueFrom:
                      fieldRef:
                        fieldPath: status.hostIP
                  - name: JOB_NAME
                    valueFrom:
                      fieldRef:
                        fieldPath: metadata.labels['job-name']
                image: docker.apple.com/xxli/dataglow-wordcount:xxli-latest
                imagePullPolicy: Always
                name: dataglow-wordcount-xxli
                ports:
                  - containerPort: 8081
                resources:
                  limits:
                    cpu: "40"
                    memory: 40Gi
                  requests:
                    cpu: "30"
                    memory: 35Gi
                volumeMounts:
                  - mountPath: /localssd/
                    name: local-ssd
            enableServiceLinks: false
            priorityClassName: default
            restartPolicy: OnFailure
            serviceAccountName: workflow
            tolerations:
              - effect: NoSchedule
                key: compute_ssd_spot
                operator: Equal
                value: "true"
            volumes:
              - hostPath:
                  path: /mnt/disks/ssd
                  type: DirectoryOrCreate
                name: local-ssd
        ttlSecondsAfterFinished: 1209600
    """
    response = requests.post(url, headers=headers, auth=auth, data=yaml_str)
    if response.status_code == 200:
        print (f"""{url} RESPONSE IS:{response.text} """)
        print("SUBMIT DATAGLOW JOB SUCCESS")
        return response.text
    else:
        print("Request failed with status code {}".format(response.status_code))
        raise Exception(f"Invalid response for url {url}:", response.text)

def get_dataglow_job_status(jobId):
    url = f"""{http_base_url}/job/status"""
    auth = ('username', 'password')
    params = {'job-id': jobId}
    response = requests.get(url, params=params, auth=auth)
    if response.status_code == 200:
        print (f"""{url} RESPONSE IS:{response.text} """)
        print("GET DATAGLOW JOB STATUS SUCCESS")
        return response.text
    else:
        print("Request failed with status code {}".format(response.status_code))
        raise Exception(f"Invalid response for url {url}:", response.text)

def delete_dataglow_job(jobId):
    url = f"""{http_base_url}/{jobId}"""
    auth = ('username', 'password')
    response = requests.delete(url, auth=auth)
    if response.status_code == 200:
        print (f"""{url} RESPONSE IS:{response.text} """)
        print("DELETE DATAGLOW JOB SUCCESS")
    else:
        print("Request failed with status code {}".format(response.status_code))
        raise Exception(f"Invalid response for url {url}: ", response.text)               

dag = DAG('check_dataglow_gateway',
          max_active_runs=1,
          schedule_interval='*/2 * * * *',
          dagrun_timeout=timedelta(minutes=4),
          default_args=default_args,
          description='Check DATAGLOW GATEWAY'
          )

def check_job_status(jobId):
    start_time = time.time()
    while True:
        jobStatusText = get_dataglow_job_status(jobId)
        jobStatus = json.loads(jobStatusText)
        if jobStatus.length != 1:
            raise Exception(f"""can not get job status with jobId is {jobId} """)

        status = jobStatus[0].get("status")
        if status == "JobCompleted":
            return "JobCompleted"
        elif time.time() - start_time > 600:
            raise Exception("Job timed out.")
        else:
            time.sleep(60)

def check_dataglow_gateway():
    text = post_dataglow_job()
    jobId = json.loads(text)['job-id']
    check_job_status(jobId)
    delete_dataglow_job(jobId)


check_api_status_task = PythonOperator(
    task_id='check_dataglow_gateway',
    python_callable=check_dataglow_gateway,
    dag=dag
)