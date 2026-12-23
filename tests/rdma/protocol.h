/* The RDMA test server's protocol part: requests and answers as bytes, with
 * no idea of what carries them */
#include <stddef.h>

/* Choose "http" or "redis"; returns 0 for any other name */
int protocol_select(const char *name);

/* Length of the first whole request in `in`, 0 if there is none yet */
size_t protocol_request_len(const char *in, size_t len);

/* The answer to the whole request at `request`: its length, and its bytes in
 * `*out`, which the caller frees */
size_t protocol_answer(const char *request, char **out);
