#include <stdlib.h>

#include "config.h"
#include "log.h"
#include "server.h"

int main(int argc, char **argv)
{
    config_t cfg;
    config_result_t result = config_parse(&cfg, argc, argv);
    if (result == CONFIG_HELP) {
        return EXIT_SUCCESS;
    }
    if (result == CONFIG_ERROR) {
        return EXIT_FAILURE;
    }

    log_init(cfg.log_level);
    return server_run(&cfg) == 0 ? EXIT_SUCCESS : EXIT_FAILURE;
}
