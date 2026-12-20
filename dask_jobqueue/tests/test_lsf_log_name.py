from dask_jobqueue.lsf import LSFJob


def test_log_files_use_job_name(tmp_path):
    job = LSFJob(cores=1, memory="1GB", job_name="myjob", name="cluster-0",
                 log_directory=str(tmp_path), lsf_units="mb")
    assert f"#BSUB -o {tmp_path}/myjob-%J.out" in job.job_header
    assert f"#BSUB -e {tmp_path}/myjob-%J.err" in job.job_header
