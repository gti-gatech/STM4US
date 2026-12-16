from dataclasses import dataclass

@dataclass
class PMDCodePipeline:
    """Configuration for a PMD codepipeline for PMD related Lambda functions."""
    method: str
    lambda_id: str
    handler_path: str
    pipeline_name: str
    action_name: str
    run_order: int
    

PMD_CODE_PIPELINES = [

    # retrieve-pmd-arcadis
    PMDCodePipeline(
        method="POST",
        lambda_id="retrieve-pmd-arcadis",
        handler_path="aws_lambda/retrieve_pmd_arcadis",
        pipeline_name="RetrievePMDArcadisPipeline",
        action_name="TestPMDRetrieve",
        run_order=1,
    ),

    # calculate-performance-metrics
    PMDCodePipeline(
        method="POST",
        lambda_id="calculate-performance-metrics",
        handler_path="aws_lambda/calculate_performance_metrics",
        pipeline_name="PMDCalculatePipeline",
        action_name="TestPMDCalculate",
        run_order=2,
    ),

    # aggregate-performance-metrics
    PMDCodePipeline(
        method="POST",
        lambda_id="aggregate-performance-metrics",
        handler_path="aws_lambda/aggregate_performance_metrics",
        pipeline_name="PMDAggregatePipeline",
        action_name="TestPMDAggregate",
        run_order=3,
    ),

    # delete-pmd-arcadis
    PMDCodePipeline(
        method="DELETE",
        lambda_id="delete-pmd-arcadis",
        handler_path="aws_lambda/delete_pmd_arcadis",
        pipeline_name="DeletePMDArcadisPipeline",
        action_name="TestPMDDelete",
        run_order=4,
    ),
    
]