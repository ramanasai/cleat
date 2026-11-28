CREATE UNIQUE INDEX cleat_job_task ON cleat_job (workflow_id, task_name)
    WHERE workflow_id IS NOT NULL
      AND task_name IS NOT NULL;
