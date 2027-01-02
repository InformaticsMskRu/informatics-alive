import os

# avialable cofig modules
DEV_CONFIG_MODULE = 'rmatics.config.DevConfig'
TEST_CONFIG_MODULE = 'rmatics.config.TestConfig'
PROD_CONFIG_MODULE = 'rmatics.config.ProdConfig'

# env-config mapping
CONFIG_ENV_MODULES = {
    'development': DEV_CONFIG_MODULE,
    'testing': TEST_CONFIG_MODULE,
    'production': PROD_CONFIG_MODULE,
}


def get_config_from_env() -> str:
    """Determine appropriate config class based on provided env var

    :return: path to config module
    """
    ENV = os.getenv('FLASK_ENV', 'development')
    # failback to dev, if `FLASK_ENV` has invalid value
    return CONFIG_ENV_MODULES.get(ENV, DEV_CONFIG_MODULE)


def bool_(v: str = None) -> bool:
    """Cast bool string representation into actual Bool type
    
    :param v: String, representing bool, e.g. 'True', 'yes'
    :return: Boolean cast result
    """
    if type(v) is bool:
        return v
    if isinstance(v, str) is False:
        return False
    return v.lower() in ('yes', 'true', 't', '1')


class BaseConfig:
    # global
    DEBUG = False
    TESTING = False

    # secrets
    SECRET_KEY = os.getenv('SECRET_KEY', 'secret_key')

    # databases
    URL_ENCODER_ALPHABET = os.getenv('URL_ENCODER_ALPHABET', 'abcdefg')

    MONGO_URI = os.getenv('MONGO_URI', 'mongodb://user:pass@localhost/test')
    MONGO_SERVER_SELECTION_TIMEOUT_MS = 1000
    MONGO_SOCKET_TIMEOUT_MS = 1000
    MONGO_CONNECT_TIMEOUT_MS = 1000

    SQLALCHEMY_DATABASE_URI = os.getenv('SQLALCHEMY_DATABASE_URI',
                                        'mysql+pymysql://root:@localhost:3306/')
    SQLALCHEMY_TRACK_MODIFICATIONS = False
    SQLALCHEMY_ECHO = False
    SQLALCHEMY_POOL_SIZE = 10
    SQLALCHEMY_POOL_RECYCLE = 90

    REDIS_URL = os.getenv('REDIS_URL', 'redis://@localhost:6379/0')

    # services
    JUDGES_CONFIG_PATH = os.getenv('JUDGES_CONFIG_PATH', None)
    DEFAULT_JUDGE_ID = os.getenv('DEFAULT_JUDGE_ID', None)


    # notification
    EJUDGE_NOTIFY_GROUP = os.getenv('EJUDGE_NOTIFY_GROUP', 'rmatics')

    CENTRIFUGO_URL = os.getenv('CENTRIFUGO_URL', 'http://localhost:1377')
    CENTRIFUGO_API_KEY = os.getenv('CENTRIFUGO_API_KEY', 'foo')

    # metrics: ejudge-listener's broker, to report its queue size
    METRICS_LISTENER_BROKER_URL = os.getenv('METRICS_LISTENER_BROKER_URL')

    # celery
    CELERY_CONFIG = {
        "broker_url": os.getenv('CELERY_BROKER_URL', 'redis://localhost:6379/0'),
        "result_backend": os.getenv('CELERY_BROKER_URL', 'redis://localhost:6379/0'),
        "task_ignore_result": bool_(os.getenv('CELERY_TASK_IGNORE_RESULT', False)),
        "imports": (
            'rmatics.ejudge.submit_queue.task',
            'rmatics.tasks.notify'
        ),
        "worker_max_memory_per_child": 250_000,  # 250MB
        "broker_transport_options": {
            'fanout_prefix': True,
            'fanout_patterns': True,
            'visibility_timeout': 24 * 60 * 60,  # 24 hours
        },
        "worker_hijack_root_logger": False
    }


class DevConfig(BaseConfig):
    ...


class TestConfig(BaseConfig):
    DEBUG = True
    TESTING = True
    SQLALCHEMY_ECHO = False


class ProdConfig(BaseConfig):
    SQLALCHEMY_ECHO = False


CONFIG_MODULE = get_config_from_env()
