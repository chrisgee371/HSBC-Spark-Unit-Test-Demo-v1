from setuptools import setup, find_packages
setup(
    name = 'HSBC-Spark-Unit-Test-Demo-v1-Pipeline1',
    version = '1.0',
    packages = (
      find_packages(include = ('hsbcsparkunittestdemov1pipeline1*', ))
      + ['prophecy_config_instances.hsbcsparkunittestdemov1pipeline1']
    ),
    package_dir = {'prophecy_config_instances.hsbcsparkunittestdemov1pipeline1' : 'configs/resources/hsbcsparkunittestdemov1pipeline1'},
    package_data = {'prophecy_config_instances.hsbcsparkunittestdemov1pipeline1' : ['*.json', '*.py', '*.conf']},
    description = 'workflow',
    install_requires = [
'prophecy-libs==2.1.10'],
    entry_points = {
'console_scripts' : [
'main = hsbcsparkunittestdemov1pipeline1.pipeline:main'], },
    data_files = [(".prophecy", [".prophecy/workflow.latest.json"])],
    extras_require = {
'test' : ['pytest', 'pytest-html', 'pytest-cov'], }
)
