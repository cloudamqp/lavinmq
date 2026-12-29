require "../spec_helper"

describe LavinMQ::HTTP::UsersController do
  describe "GET /api/users" do
    it "should return all users" do
      with_http_server do |http, _|
        response = http.get("/api/users")
        response.status_code.should eq 200
        body = JSON.parse(response.body)
        body.as_a.empty?.should be_false
        keys = ["name", "password_hash", "hashing_algorithm"]
        body.as_a.each { |v| keys.each { |k| v.as_h.keys.should contain(k) } }
      end
    end

    it "should refuse non administrators" do
      with_http_server do |http, s|
        s.users.create("arnold", "pw", [LavinMQ::Tag::PolicyMaker])
        hdrs = ::HTTP::Headers{"Authorization" => "Basic YXJub2xkOnB3"}
        response = http.get("/api/users", headers: hdrs)
        response.status_code.should eq 403
      end
    end
  end
  describe "GET /api/users/without-permissions" do
    it "should return users without access to any vhost" do
      with_http_server do |http, s|
        s.users.create("alan", "alan")
        response = http.get("/api/users/without-permissions")
        response.status_code.should eq 200
        body = JSON.parse(response.body)
        body.as_a.empty?.should be_false
      end
    end
  end
  describe "POST /api/users/bulk-delete" do
    it "should delete users in bulk" do
      with_http_server do |http, s|
        s.users.create("alan1", "alan")
        s.users.create("alan2", "alan")
        body = <<-JSON
          {
            "users": ["alan1", "alan2"]
          }
          JSON
        response = http.post("/api/users/bulk-delete", body: body)
        response.status_code.should eq 204
      end
    end

    it "should persist deleted users to disk" do
      with_http_server do |http, s|
        s.users.create("alan1", "alan")
        s.users.create("alan2", "alan")
        body = %({"users": ["alan1", "alan2"]})
        response = http.post("/api/users/bulk-delete", body: body)
        response.status_code.should eq 204
        reloaded = LavinMQ::Auth::UserStore.new(s.data_dir, nil)
        reloaded["alan1"]?.should be_nil
        reloaded["alan2"]?.should be_nil
      end
    end

    it "should delete no users if a name is not a string" do
      with_http_server do |http, s|
        s.users.create("alan1", "alan")
        response = http.post("/api/users/bulk-delete", body: %({"users": ["alan1", 1]}))
        response.status_code.should eq 400
        s.users["alan1"]?.should_not be_nil
      end
    end

    it "should handle request with empty body" do
      with_http_server do |http, _|
        response = http.post("/api/users/bulk-delete", body: "")
        response.status_code.should eq 400
        body = JSON.parse(response.body)
        body["reason"].as_s.should match(/Field .+ is required/)
      end
    end

    it "should handle unexpected input" do
      with_http_server do |http, _|
        response = http.post("/api/users/bulk-delete", body: "\"{}\"")
        response.status_code.should eq 400
      end
    end

    it "should handle invalid JSON" do
      with_http_server do |http, _|
        response = http.post("/api/users/bulk-delete", body: "a")
        response.status_code.should eq 400
        body = JSON.parse(response.body)
        body["reason"].as_s.should eq("Malformed JSON")
      end
    end
  end
  describe "GET /api/users/name" do
    it "should return user" do
      with_http_server do |http, s|
        s.users.create("alan", "alan")
        response = http.get("/api/users/alan")
        response.status_code.should eq 200
      end
    end
  end
  describe "PUT /api/users/name" do
    it "should create user with password" do
      with_http_server do |http, s|
        body = <<-JSON
          {
            "password": "test"
          }
          JSON
        response = http.put("/api/users/alan", body: body)
        response.status_code.should eq 201
        u = s.users["alan"]
        ok = u.password.try &.verify("test")
        ok.should be_true
      end
    end

    it "should create user with password_hash" do
      with_http_server do |http, s|
        body = <<-JSON
          {
            "password_hash": "kI3GCqW5JLMJa4iX1lo7X4D6XbYqlLgxIs30+P6tENUV2POR"
          }
          JSON
        response = http.put("/api/users/alan", body: body)
        response.status_code.should eq 201
        u = s.users["alan"]
        password = u.password.should_not be_nil
        password.verify("test12").should be_true
      end
    end

    it "should return 400 when password_hash is null" do
      with_http_server do |http, _|
        response = http.put("/api/users/alan", body: %({"password_hash": null}))
        response.status_code.should eq 400
      end
    end

    it "should return 400 when password_hash is a non-string type" do
      with_http_server do |http, _|
        response = http.put("/api/users/alan", body: %({"password_hash": 123}))
        response.status_code.should eq 400
      end
    end

    it "should return 400 for an unsupported hashing_algorithm" do
      with_http_server do |http, _|
        body = %({"password_hash": "abc", "hashing_algorithm": "rabbit_password_hashing_xyz"})
        response = http.put("/api/users/alan", body: body)
        response.status_code.should eq 400
      end
    end

    it "should return 400 for an empty hashing_algorithm" do
      with_http_server do |http, _|
        body = %({"password_hash": "abc", "hashing_algorithm": ""})
        response = http.put("/api/users/alan", body: body)
        response.status_code.should eq 400
      end
    end

    {
      "salt" => "$2a$10$#{"*" * 53}",
      "cost" => "$2a$99$PuoK2zgHy/NHRU3CRUCidOKaSTwFkv97Sm.zTspKZRWJkn6l37YOe",
    }.each do |part, hash|
      it "should return 400 for a bcrypt hash with an invalid #{part}" do
        with_http_server do |http, s|
          body = {password_hash: hash, hashing_algorithm: "lavinmq_bcrypt"}.to_json
          response = http.put("/api/users/alan", body: body)
          response.status_code.should eq 400
          JSON.parse(response.body)["reason"].as_s.should eq "Invalid password hash: Invalid #{part}"
          s.users["alan"]?.should be_nil
        end
      end
    end

    it "should create user with empty password_hash" do
      with_http_server do |http, _|
        body = <<-JSON
          {
            "password_hash": ""
          }
          JSON
        response = http.put("/api/users/alan", body: body)
        response.status_code.should eq 201
        hrds = HTTP::Headers{"Authorization" => "Basic YWxhbjo="} # alan:
        response = http.get("/api/users/alan", headers: hrds)
        response.status_code.should eq 401
      end
    end

    it "should expose null hashing_algorithm for passwordless user" do
      with_http_server do |http, _|
        body = %({"password_hash": ""})
        http.put("/api/users/alan", body: body)
        response = http.get("/api/users/alan")
        response.status_code.should eq 200
        parsed = JSON.parse(response.body)
        parsed["password_hash"].as_s.should eq ""
        parsed["hashing_algorithm"].raw.should be_nil
      end
    end

    it "should create user with uniq tags" do
      with_http_server do |http, s|
        body = <<-JSON
          {
            "password": "test",
            "tags": "management,management"
          }
          JSON
        response = http.put("/api/users/alan", body: body)
        response.status_code.should eq 201
        s.users["alan"].tags.size.should eq 1
        s.users["alan"].tags.should eq([LavinMQ::Tag::Management])
      end
    end

    it "should update user" do
      with_http_server do |http, s|
        s.users.create("alan", "pw")
        body = <<-JSON
          {
            "password": "test",
            "tags": "management"
          }
          JSON
        response = http.put("/api/users/alan", body: body)
        response.status_code.should eq 204
        s.users["alan"].tags.should eq([LavinMQ::Tag::Management])
      end
    end

    it "should update user with uniq tags" do
      with_http_server do |http, s|
        s.users.create("alan", "pw")
        body = <<-JSON
          {
            "password": "test",
            "tags": "management,management"
          }
          JSON
        response = http.put("/api/users/alan", body: body)
        response.status_code.should eq 204
        s.users["alan"].tags.size.should eq 1
        s.users["alan"].tags.should eq([LavinMQ::Tag::Management])
      end
    end

    it "should handle request with empty body" do
      with_http_server do |http, _|
        response = http.put("/api/users/alice", body: "")
        response.status_code.should eq 400
        body = JSON.parse(response.body)
        body["reason"].as_s.should match(/Field .+ is required/)
      end
    end

    it "should handle unexpected input" do
      with_http_server do |http, _|
        response = http.put("/api/users/alice", body: "\"{}\"")
        response.status_code.should eq 400
      end
    end

    it "should handle invalid JSON" do
      with_http_server do |http, _|
        response = http.put("/api/users/alice", body: "a")
        response.status_code.should eq 400
        body = JSON.parse(response.body)
        body["reason"].as_s.should eq("Malformed JSON")
      end
    end

    it "should not create user if disk is full" do
      # Also for the stats loop, which otherwise starts flow again
      free_disk_min = LavinMQ::Config.instance.free_disk_min
      LavinMQ::Config.instance.free_disk_min = Int64::MAX
      with_http_server do |http, s|
        s.flow(false)
        body = <<-JSON
          {
            "password": "test"
          }
          JSON
        response = http.put("/api/users/alan", body: body)
        response.status_code.should eq 412
        body = JSON.parse(response.body)
        body["reason"].as_s.should eq("Server low on disk space, can not create new user")
      ensure
        s.flow(true)
      end
    ensure
      LavinMQ::Config.instance.free_disk_min = free_disk_min if free_disk_min
    end
  end

  describe "GET /api/users/user/permissions" do
    it "should return permissions for user" do
      with_http_server do |http, _|
        response = http.get("/api/users/guest/permissions")
        response.status_code.should eq 200
        body = JSON.parse(response.body)
        body.as_a.empty?.should be_false
        keys = ["user", "vhost", "configure", "write", "read"]
        body.as_a.each { |v| keys.each { |k| v.as_h.keys.should contain(k) } }
      end
    end
  end

  describe "PUT /api/auth/hash_password" do
    it "should return hashed password" do
      with_http_server do |http, _s|
        body = <<-JSON
          {
            "password": "a_pasword_to_hash"
          }
          JSON
        response = http.put("/api/auth/hash_password", body: body)
        response.status_code.should eq 200
        JSON.parse(response.body)["password_hash"].as_s.size.should eq 48
      end
    end
  end
end
