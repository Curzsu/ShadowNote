import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.nio.charset.StandardCharsets

boolean warm = vars.get('uid') == null
HttpClient client = props.get('likeBenchmarkClient') as HttpClient
if (client == null) {
    synchronized (props) {
        client = props.get('likeBenchmarkClient') as HttpClient
        if (client == null) {
            client = HttpClient.newBuilder()
                    .version(HttpClient.Version.HTTP_1_1)
                    .connectTimeout(Duration.ofSeconds(5))
                    .followRedirects(HttpClient.Redirect.NEVER)
                    .build()
            props.put('likeBenchmarkClient', client)
        }
    }
}
if (warm) {
    SampleResult.setIgnore()
    def ready = HttpRequest.newBuilder(URI.create('http://127.0.0.1:18089/actuator/health'))
            .timeout(Duration.ofSeconds(5)).GET().build()
    client.send(ready, HttpResponse.BodyHandlers.discarding())
    return
}
String action = 'http://127.0.0.1:18089/api/v1/action/like'
String body = '{"entityType":"knowpost","entityId":"' + props.getProperty('note') + '"}'
def request = HttpRequest.newBuilder(URI.create(action))
        .timeout(Duration.ofSeconds(5))
        .header('Content-Type', 'application/json')
        .header('Authorization', 'Bearer ' + vars.get('token'))
        .POST(HttpRequest.BodyPublishers.ofString(body))
        .build()
try {
    def response = client.send(request, HttpResponse.BodyHandlers.ofByteArray())
    SampleResult.setURL(request.uri().toURL())
    SampleResult.setResponseCode(Integer.toString(response.statusCode()))
    SampleResult.setResponseData(response.body())
    SampleResult.setDataEncoding(StandardCharsets.UTF_8.name())
    SampleResult.setDataType('text')
    SampleResult.setSuccessful(response.statusCode() == 200)
} catch (Exception ex) {
    SampleResult.setResponseCode(ex.getClass().getName())
    SampleResult.setResponseMessage(ex.getMessage() ?: '')
    SampleResult.setSuccessful(false)
}
