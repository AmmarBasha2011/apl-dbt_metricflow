"""مولّد تلقائياً — مكتبة dbt_metricflow لـ APL.

مكتبة dbt_metricflow للغة APL.

كل الأسماء وُلّدت آلياً من معرّفات الحزمة الحقيقية dbt_metricflow، وتُرجم كل اسم إلى مسار
Python كامل. كل عنصر يشير إلى كائن Python حقيقي في الحزمة.
"""

import re

DBT_METRICFLOW_FUNCS = {
    "مكتبة_كلي_توتوريال_دبت_متري_فلو_توتوريال_هيلبير": "dbt_metricflow.cli.tutorial.dbtMetricFlowTutorialHelper",
    "مكتبة_كلي_توتوريال_دبت_متري_فلو_توتوريال_هيلبير_احذف_عينة_فيليس": "dbt_metricflow.cli.tutorial.dbtMetricFlowTutorialHelper.remove_sample_files",
    "مكتبة_كلي_توتوريال_دبت_متري_فلو_توتوريال_هيلبير_احذف_فيليس": "dbt_metricflow.cli.tutorial.dbtMetricFlowTutorialHelper.remove_files",
    "مكتبة_كلي_توتوريال_دبت_متري_فلو_توتوريال_هيلبير_تشيك_يف_مسار_يكسيستس": "dbt_metricflow.cli.tutorial.dbtMetricFlowTutorialHelper.check_if_path_exists",
    "مكتبة_كلي_توتوريال_دبت_متري_فلو_توتوريال_هيلبير_جينيرات_دبت_بروجيكت": "dbt_metricflow.cli.tutorial.dbtMetricFlowTutorialHelper.generate_dbt_project",
    "مكتبة_كلي_توتوريال_دبت_متري_فلو_توتوريال_هيلبير_جينيرات_سيد_فيليس": "dbt_metricflow.cli.tutorial.dbtMetricFlowTutorialHelper.generate_seed_files",
    "مكتبة_كلي_توتوريال_دبت_متري_فلو_توتوريال_هيلبير_جينيرات_موديل_فيليس": "dbt_metricflow.cli.tutorial.dbtMetricFlowTutorialHelper.generate_model_files",
    "مكتبة_كلي_توتوريال_دبت_متري_فلو_توتوريال_هيلبير_شغّل_توتوريال": "dbt_metricflow.cli.tutorial.dbtMetricFlowTutorialHelper.run_tutorial",
    "مكتبة_كلي_جراف_سفج_رينديرينج_ديسبلي_داج_اس_سفج": "dbt_metricflow.cli.graph_svg_rendering.display_dag_as_svg",
    "مكتبة_كلي_دبت_كونيكتورس_ادابتير_باكيد_كلينت_ادابتير_باكيد_سقل_كلينت": "dbt_metricflow.cli.dbt_connectors.adapter_backed_client.AdapterBackedSqlClient",
    "مكتبة_كلي_دبت_كونيكتورس_ادابتير_باكيد_كلينت_ادابتير_باكيد_سقل_كلينت_أغلق": "dbt_metricflow.cli.dbt_connectors.adapter_backed_client.AdapterBackedSqlClient.close",
    "مكتبة_كلي_دبت_كونيكتورس_ادابتير_باكيد_كلينت_ادابتير_باكيد_سقل_كلينت_دري_شغّل": "dbt_metricflow.cli.dbt_connectors.adapter_backed_client.AdapterBackedSqlClient.dry_run",
    "مكتبة_كلي_دبت_كونيكتورس_ادابتير_باكيد_كلينت_ادابتير_باكيد_سقل_كلينت_ريندير_بيند_باراميتير_مفتاح": "dbt_metricflow.cli.dbt_connectors.adapter_backed_client.AdapterBackedSqlClient.render_bind_parameter_key",
    "مكتبة_كلي_دبت_كونيكتورس_ادابتير_باكيد_كلينت_ادابتير_باكيد_سقل_كلينت_كويري": "dbt_metricflow.cli.dbt_connectors.adapter_backed_client.AdapterBackedSqlClient.query",
    "مكتبة_كلي_دبت_كونيكتورس_ادابتير_باكيد_كلينت_ادابتير_باكيد_سقل_كلينت_يكسيكوت": "dbt_metricflow.cli.dbt_connectors.adapter_backed_client.AdapterBackedSqlClient.execute",
    "مكتبة_كلي_دبت_كونيكتورس_ادابتير_باكيد_كلينت_سوبورتيد_ادابتير_أنواع": "dbt_metricflow.cli.dbt_connectors.adapter_backed_client.SupportedAdapterTypes",
    "مكتبة_كلي_دبت_كونيكتورس_دبت_إعداد_اكسيسور_دبت_ارتيفاكتس": "dbt_metricflow.cli.dbt_connectors.dbt_config_accessor.dbtArtifacts",
    "مكتبة_كلي_دبت_كونيكتورس_دبت_إعداد_اكسيسور_دبت_ارتيفاكتس_بويلد_سيمانتيك_مانيفيست_فروم_دبت_بروجيكت_روت": "dbt_metricflow.cli.dbt_connectors.dbt_config_accessor.dbtArtifacts.build_semantic_manifest_from_dbt_project_root",
    "مكتبة_كلي_دبت_كونيكتورس_دبت_إعداد_اكسيسور_دبت_ارتيفاكتس_حمّل_فروم_بروجيكت_ميتاداتا": "dbt_metricflow.cli.dbt_connectors.dbt_config_accessor.dbtArtifacts.load_from_project_metadata",
    "مكتبة_كلي_دبت_كونيكتورس_دبت_إعداد_اكسيسور_دبت_باثس": "dbt_metricflow.cli.dbt_connectors.dbt_config_accessor.dbtPaths",
    "مكتبة_كلي_دبت_كونيكتورس_دبت_إعداد_اكسيسور_دبت_بروجيكت_ميتاداتا": "dbt_metricflow.cli.dbt_connectors.dbt_config_accessor.dbtProjectMetadata",
    "مكتبة_كلي_دبت_كونيكتورس_دبت_إعداد_اكسيسور_دبت_بروجيكت_ميتاداتا_حمّل_فروم_باثس": "dbt_metricflow.cli.dbt_connectors.dbt_config_accessor.dbtProjectMetadata.load_from_paths",
    "مكتبة_كلي_فاليداتيون_نتيجة_فورماتير_فاليداتيون_نتيجة_فورماتير": "dbt_metricflow.cli.validation_result_formatter.ValidationResultFormatter",
    "مكتبة_كلي_فاليداتيون_نتيجة_فورماتير_فاليداتيون_نتيجة_فورماتير_فورمات_سوماري": "dbt_metricflow.cli.validation_result_formatter.ValidationResultFormatter.format_summary",
    "مكتبة_كلي_فاليداتيون_نتيجة_فورماتير_فاليداتيون_نتيجة_فورماتير_فورمات_فاليداتيون_يسوي": "dbt_metricflow.cli.validation_result_formatter.ValidationResultFormatter.format_validation_issue",
    "مكتبة_كلي_كلي_كونفيجوراتيون_CLI_كونفيجوراتيون": "dbt_metricflow.cli.cli_configuration.CLIConfiguration",
    "مكتبة_كلي_كلي_كونفيجوراتيون_CLI_كونفيجوراتيون_سيتوب": "dbt_metricflow.cli.cli_configuration.CLIConfiguration.setup",
    "مكتبة_كلي_كلي_كونفيجوراتيون_CLI_كونفيجوراتيون_شغّل_هيلث_تشيكس": "dbt_metricflow.cli.cli_configuration.CLIConfiguration.run_health_checks",
    "مكتبة_كلي_كلي_لينك_كلي_لينك": "dbt_metricflow.cli.cli_link.CliLink",
    "مكتبة_كلي_كلي_لينك_كلي_لينك_جلب_جيثوب_ريبوسيتوري_لينك": "dbt_metricflow.cli.cli_link.CliLink.get_github_repository_link",
    "مكتبة_كلي_كلي_لينك_كلي_لينك_جلب_ريبورت_يسوي_لينك": "dbt_metricflow.cli.cli_link.CliLink.get_report_issue_link",
    "مكتبة_كلي_كلي_لينك_كلي_لينك_جلب_وقت_سبين_دوكس_لينك": "dbt_metricflow.cli.cli_link.CliLink.get_time_spine_docs_link",
    "مكتبة_كلي_كلي_نص_CLI_نص": "dbt_metricflow.cli.cli_string.CLIString",
    "مكتبة_كلي_كلي_يرورس_حمّل_سيمانتيك_مانيفيست_استثناء": "dbt_metricflow.cli.cli_errors.LoadSemanticManifestException",
    "مكتبة_كلي_كوستوم_كليك_أنواع_تسلسل_بارام_نوع": "dbt_metricflow.cli.custom_click_types.SequenceParamType",
    "مكتبة_كلي_كوستوم_كليك_أنواع_تسلسل_بارام_نوع_كونفيرت": "dbt_metricflow.cli.custom_click_types.SequenceParamType.convert",
    "مكتبة_كلي_كوستوم_كليك_أنواع_موتوالي_يكسكلوسيف_خيار": "dbt_metricflow.cli.custom_click_types.MutuallyExclusiveOption",
    "مكتبة_كلي_كوستوم_كليك_أنواع_موتوالي_يكسكلوسيف_خيار_هاندل_بارس_نتيجة": "dbt_metricflow.cli.custom_click_types.MutuallyExclusiveOption.handle_parse_result",
    "مكتبة_كلي_وتيلس_استثناء_هاندلير": "dbt_metricflow.cli.utils.exception_handler",
    "مكتبة_كلي_وتيلس_بارس_فاصلة_سيباراتيد_ينبوتس": "dbt_metricflow.cli.utils.parse_comma_separated_inputs",
    "مكتبة_كلي_وتيلس_بدء_نهاية_وقت_خيارات": "dbt_metricflow.cli.utils.start_end_time_options",
    "مكتبة_كلي_وتيلس_خطأ_يف_نوت_ين_دبت_بروجيكت": "dbt_metricflow.cli.utils.error_if_not_in_dbt_project",
    "مكتبة_كلي_وتيلس_دبت_بروجيكت_ملف_يكسيستس": "dbt_metricflow.cli.utils.dbt_project_file_exists",
    "مكتبة_كلي_وتيلس_فاليدات_حد": "dbt_metricflow.cli.utils.validate_limit",
    "مكتبة_كلي_وتيلس_كونفيرت_إلى_تاريخ_ووقت": "dbt_metricflow.cli.utils.convert_to_datetime",
    "مكتبة_كلي_وتيلس_كويري_خيارات": "dbt_metricflow.cli.utils.query_options",
    "مكتبة_كلي_وتيلس_يتشو_سيمانتيك_مانيفيست_كونتيكست": "dbt_metricflow.cli.utils.echo_semantic_manifest_context",
}

DBT_METRICFLOW_CONSTS = {
    "مكتبة_كلي_باكاج_NAME": "dbt_metricflow.cli.PACKAGE_NAME",
    "مكتبة_كلي_توتوريال_دبت_متري_فلو_توتوريال_هيلبير_عينة_DBT_MODEL_ديريكتوري": "dbt_metricflow.cli.tutorial.dbtMetricFlowTutorialHelper.SAMPLE_DBT_MODEL_DIRECTORY",
    "مكتبة_كلي_توتوريال_دبت_متري_فلو_توتوريال_هيلبير_عينة_DBT_بروجيكت_ديريكتوري": "dbt_metricflow.cli.tutorial.dbtMetricFlowTutorialHelper.SAMPLE_DBT_PROJECT_DIRECTORY",
    "مكتبة_كلي_توتوريال_دبت_متري_فلو_توتوريال_هيلبير_عينة_SEED_ديريكتوري": "dbt_metricflow.cli.tutorial.dbtMetricFlowTutorialHelper.SAMPLE_SEED_DIRECTORY",
    "مكتبة_كلي_توتوريال_دبت_متري_فلو_توتوريال_هيلبير_عينة_ساورسيس_FILE": "dbt_metricflow.cli.tutorial.dbtMetricFlowTutorialHelper.SAMPLE_SOURCES_FILE",
    "مكتبة_كلي_توتوريال_دبت_متري_فلو_توتوريال_هيلبير_عينة_موديلس_ديريكتوري": "dbt_metricflow.cli.tutorial.dbtMetricFlowTutorialHelper.SAMPLE_MODELS_DIRECTORY",
    "مكتبة_كلي_دبت_كونيكتورس_ادابتير_باكيد_كلينت_داتابريكس_SQL_واريهاوس_يكسبلين_PLAN_ERROR_KEY": "dbt_metricflow.cli.dbt_connectors.adapter_backed_client.DATABRICKS_SQL_WAREHOUSE_EXPLAIN_PLAN_ERROR_KEY",
    "مكتبة_كلي_دبت_كونيكتورس_ادابتير_باكيد_كلينت_داتابريكس_كلوستير_يكسبلين_PLAN_ERROR_KEY": "dbt_metricflow.cli.dbt_connectors.adapter_backed_client.DATABRICKS_CLUSTER_EXPLAIN_PLAN_ERROR_KEY",
    "مكتبة_كلي_كلي_كونفيجوراتيون_CLI_كونفيجوراتيون_DBT_بروجيكت_DIR_ENV_VAR_NAME": "dbt_metricflow.cli.cli_configuration.CLIConfiguration.DBT_PROJECT_DIR_ENV_VAR_NAME",
    "مكتبة_كلي_كلي_كونفيجوراتيون_CLI_كونفيجوراتيون_DBT_بروفيليس_DIR_ENV_VAR_NAME": "dbt_metricflow.cli.cli_configuration.CLIConfiguration.DBT_PROFILES_DIR_ENV_VAR_NAME",
    "مكتبة_كلي_كلي_كونفيجوراتيون_CLI_كونفيجوراتيون_LOG_FILE_NAME": "dbt_metricflow.cli.cli_configuration.CLIConfiguration.LOG_FILE_NAME",
    "مكتبة_كلي_كلي_كونفيجوراتيون_CLI_كونفيجوراتيون_LOG_SETUP_ميساج": "dbt_metricflow.cli.cli_configuration.CLIConfiguration.LOG_SETUP_MESSAGE",
    "مكتبة_كلي_كلي_كونفيجوراتيون_باكاج_NAME": "dbt_metricflow.cli.cli_configuration.PACKAGE_NAME",
    "مكتبة_كلي_كلي_لينك_كلي_لينك_TIME_SPINE_DOCS": "dbt_metricflow.cli.cli_link.CliLink.TIME_SPINE_DOCS",
    "مكتبة_كلي_كلي_لينك_كلي_لينك_ريبورت_ISSUE": "dbt_metricflow.cli.cli_link.CliLink.REPORT_ISSUE",
    "مكتبة_كلي_كلي_لينك_كلي_لينك_ريبوسيتوري": "dbt_metricflow.cli.cli_link.CliLink.REPOSITORY",
    "مكتبة_كلي_كلي_نص_CLI_نص_LOG_FILE_بريفيكس": "dbt_metricflow.cli.cli_string.CLIString.LOG_FILE_PREFIX",
    "مكتبة_كلي_كلي_نص_CLI_نص_ارتيفاكت_PATH": "dbt_metricflow.cli.cli_string.CLIString.ARTIFACT_PATH",
    "مكتبة_كلي_كلي_نص_CLI_نص_ارتيفاكت_موديفيد_TIME": "dbt_metricflow.cli.cli_string.CLIString.ARTIFACT_MODIFIED_TIME",
    "مكتبة_كلي_كونستانتس_MAX_LIST_وبجيكت_يليمينتس": "dbt_metricflow.cli.constants.MAX_LIST_OBJECT_ELEMENTS",
    "مكتبة_كلي_كونستانتس_افتراضي_نتيجة_ديسيمال_بلاسيس": "dbt_metricflow.cli.constants.DEFAULT_RESULT_DECIMAL_PLACES",
    "مكتبة_كلي_مين_MAX_LIST_وبجيكت_يليمينتس": "dbt_metricflow.cli.main.MAX_LIST_OBJECT_ELEMENTS",
    "مكتبة_كلي_مين_باكاج_NAME": "dbt_metricflow.cli.main.PACKAGE_NAME",
}

IMPORT_MODULES = ['dbt_metricflow', 'dbt_metricflow.cli', 'dbt_metricflow.cli.cli_configuration', 'dbt_metricflow.cli.cli_errors', 'dbt_metricflow.cli.cli_link', 'dbt_metricflow.cli.cli_string', 'dbt_metricflow.cli.constants', 'dbt_metricflow.cli.custom_click_types', 'dbt_metricflow.cli.dbt_connectors.adapter_backed_client', 'dbt_metricflow.cli.dbt_connectors.dbt_config_accessor', 'dbt_metricflow.cli.graph_svg_rendering', 'dbt_metricflow.cli.main', 'dbt_metricflow.cli.tutorial', 'dbt_metricflow.cli.utils', 'dbt_metricflow.cli.validation_result_formatter']
IMPORT_CHECK = r"(?<![\w.])(?:dbt_metricflow)\."
IMPORT_STATEMENT = "import " + ", ".join(IMPORT_MODULES)

DBT_METRICFLOW_HELP = [
    "# dbt_metricflow - مكتبة dbt_metricflow للغة APL",
]

_DBT_METRICFLOW_TOKEN = re.compile(
    r"(?P<dot>\.)?"
    r"(?P<word>(?!\d)[\w\u064B-\u065F\u0670]+)"
    r"(?P<open>\s*\()?"
)

USER_NAMES = set()


def _dbt_metricflow_replace(match):
    dot = match.group("dot")
    word = match.group("word")
    open_paren = match.group("open")
    if word in USER_NAMES:
        return match.group(0)
    if dot:
        return match.group(0)
    if word in DBT_METRICFLOW_CONSTS:
        return DBT_METRICFLOW_CONSTS[word]
    if word in DBT_METRICFLOW_FUNCS:
        return DBT_METRICFLOW_FUNCS[word] + (open_paren or "")
    return match.group(0)


def DBT_METRICFLOW_SUBSTITUTE(text):
    """يترجم كلمات المكتبة في نص واحد ويُرجع المترجم."""
    if not text:
        return text
    return _DBT_METRICFLOW_TOKEN.sub(_dbt_metricflow_replace, text)
