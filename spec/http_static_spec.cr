require "./spec_helper"

describe LavinMQ::HTTP::StaticController do
  it "GET /robots.txt" do
    with_http_server do |http, _|
      response = ::HTTP::Client.get "http://#{http.addr}/robots.txt"
      response.status_code.should eq 200
      response.headers["Content-Type"].should contain("text/plain")
      response.body.should contain("Disallow")
    end
  end

  it "GET /img/favicon.png" do
    with_http_server do |http, _|
      response = ::HTTP::Client.get "http://#{http.addr}/img/favicon.png"
      response.status_code.should eq 200
      response.headers["Content-Type"].should contain("image/png")
    end
  end

  it "returns 304 Not Modified for unchanged static files" do
    with_http_server do |http, _|
      response = ::HTTP::Client.get "http://#{http.addr}/robots.txt"
      response.status_code.should eq 200
      last_modified = response.headers["Last-Modified"]

      cached = ::HTTP::Client.get("http://#{http.addr}/robots.txt",
        headers: HTTP::Headers{"If-Modified-Since" => last_modified})
      cached.status_code.should eq 304
      cached.body.should be_empty

      stale = ::HTTP::Client.get("http://#{http.addr}/robots.txt",
        headers: HTTP::Headers{"If-Modified-Since" => HTTP.format_time(Time.unix(0))})
      stale.status_code.should eq 200
      stale.body.should contain("Disallow")
    end
  end
end
