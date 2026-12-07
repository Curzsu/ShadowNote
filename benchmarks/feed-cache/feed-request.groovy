import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import org.apache.jmeter.threads.JMeterContextService

vars.put('scheduleStart', Long.toString(JMeterContextService.getTestStartTime()))
vars.put('feedSource', '')
HttpClient client = props.get('feedBenchmarkClient') as HttpClient
if (client == null) {
    synchronized (props) {
        client = props.get('feedBenchmarkClient') as HttpClient
        if (client == null) {
            client = HttpClient.newBuilder()
                    .version(HttpClient.Version.HTTP_1_1)
                    .connectTimeout(Duration.ofSeconds(5))
                    .build()
            props.put('feedBenchmarkClient', client)
        }
    }
}

def endpoint = URI.create('http://127.0.0.1:18089/api/v1/knowposts/feed?page=' + vars.get('page') + '&size=20')
def request = HttpRequest.newBuilder(endpoint).timeout(Duration.ofSeconds(5)).GET().build()
try {
    def response = client.send(request, HttpResponse.BodyHandlers.ofByteArray())
    String source = response.headers().firstValue('X-Feed-Bench-Source').orElse('')
    vars.put('feedSource', source)
    SampleResult.setResponseCode(Integer.toString(response.statusCode()))
    SampleResult.setResponseData(response.body())
    SampleResult.setDataEncoding('UTF-8')
    SampleResult.setDataType('text')
    SampleResult.setSuccessful(response.statusCode() == 200 && source in ['db', 'redis', 'local'])
} catch (Exception ex) {
    SampleResult.setResponseCode(ex.getClass().getName())
    SampleResult.setResponseMessage(ex.getMessage() ?: '')
    SampleResult.setSuccessful(false)
}
