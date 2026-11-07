require "../spec_helper"

class PageSpecItem
  include LavinMQ::SortableJSON
  class_property built = 0
  property? gone = false

  def initialize(@name : String, @n : Int32)
  end

  def details_tuple
    @@built += 1
    raise "gone" if @gone
    i = @name.lchop("item").to_i
    {
      name:   @name,
      n:      @n,
      label:  i.even? ? "B#{i}" : "a#{i}",
      flag:   i % 3 == 0,
      opt:    i.odd? ? i : nil,
      state:  LavinMQ::QueueState.from_value(i % 3),
      nested: {v: (i * 7 % 10).to_f},
      list:   [@name],
    }
  end
end

class PageSpecOther
  include LavinMQ::SortableJSON

  def initialize(@name : String, @n : UInt64)
  end

  def details_tuple
    {name: @name, n: @n, nested: {v: @n}}
  end
end

class PageSpecController < LavinMQ::HTTP::Controller
  class_property items = Array(LavinMQ::SortableJSON).new

  private def register_routes
    get "/api/page-spec" { |context, _| page(context, self.class.items.dup) }
  end
end

private def page_spec_get(controller, query) : JSON::Any
  io = IO::Memory.new
  request = ::HTTP::Request.new("GET", "/api/page-spec?#{query}")
  context = ::HTTP::Server::Context.new(request, ::HTTP::Server::Response.new(io))
  begin
    controller.call(context)
  rescue LavinMQ::HTTP::Controller::HaltRequest
  end
  context.response.close
  JSON.parse(::HTTP::Client::Response.from_io(io.rewind).body)
end

describe LavinMQ::HTTP::Controller do
  describe "#page" do
    items = (0...10).map { |i| PageSpecItem.new("item#{i}", 9 - i).as(LavinMQ::SortableJSON) }

    it "builds details only for the items on the page" do
      with_amqp_server do |s|
        PageSpecController.items = items
        PageSpecItem.built = 0
        body = page_spec_get(PageSpecController.new(s), "page=2&page_size=3")
        body["items"].as_a.map(&.["name"]).should eq ["item3", "item4", "item5"]
        body["item_count"].should eq 3
        body["filtered_count"].should eq 10
        body["total_count"].should eq 10
        body["page_count"].should eq 4
        PageSpecItem.built.should eq 3
      end
    end

    it "filters and counts without building details" do
      with_amqp_server do |s|
        PageSpecController.items = items
        PageSpecItem.built = 0
        body = page_spec_get(PageSpecController.new(s), "page=1&page_size=2&name=item1")
        body["items"].as_a.map(&.["name"]).should eq ["item1"]
        body["filtered_count"].should eq 1
        body["total_count"].should eq 10
        PageSpecItem.built.should eq 1
      end
    end

    it "leaves out an item that can't be described, filling its slot and not counting it" do
      with_amqp_server do |s|
        PageSpecController.items = items
        items[4].as(PageSpecItem).gone = true
        begin
          body = page_spec_get(PageSpecController.new(s), "page=2&page_size=3")
          body["items"].as_a.map(&.["name"]).should eq ["item3", "item5", "item6"]
          body["item_count"].should eq 3
          body["filtered_count"].should eq 9
          body["page_count"].should eq 3
        ensure
          items[4].as(PageSpecItem).gone = false
        end
      end
    end

    it "selects columns" do
      with_amqp_server do |s|
        PageSpecController.items = items
        body = page_spec_get(PageSpecController.new(s), "page=1&page_size=1&columns=n,missing")
        body["items"].as_a.first.as_h.keys.should eq ["n"]
      end
    end

    it "sorts by any column" do
      with_amqp_server do |s|
        PageSpecController.items = items
        c = PageSpecController.new(s)
        names = ->(q : String) { page_spec_get(c, "page=1&page_size=10&#{q}")["items"].as_a.map(&.["name"].as_s.lchop("item").to_i) }
        names.call("sort=n").should eq [9, 8, 7, 6, 5, 4, 3, 2, 1, 0]
        names.call("sort=n&sort_reverse=true").should eq [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]
        names.call("sort=n&sort_reverse=FALSE").should eq [9, 8, 7, 6, 5, 4, 3, 2, 1, 0]
        names.call("sort=label").should eq [1, 3, 5, 7, 9, 0, 2, 4, 6, 8]
        names.call("sort=flag").should eq [1, 2, 4, 5, 7, 8, 0, 3, 6, 9]
        names.call("sort=opt").should eq [0, 2, 4, 6, 8, 1, 3, 5, 7, 9]
        names.call("sort=nested.v").should eq [0, 3, 6, 9, 2, 5, 8, 1, 4, 7]
        names.call("sort=state").should eq [0, 3, 6, 9, 1, 4, 7, 2, 5, 8]
        names.call("sort=missing").should eq [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]
        names.call("sort=n&name=item[0-4]&use_regex=true").should eq [4, 3, 2, 1, 0]
        items[4].as(PageSpecItem).gone = true
        begin
          names.call("sort=n").should eq [9, 8, 7, 6, 5, 3, 2, 1, 0]
        ensure
          items[4].as(PageSpecItem).gone = false
        end
      end
    end

    it "sorts items of different types" do
      with_amqp_server do |s|
        PageSpecController.items = [PageSpecOther.new("max", 1_u64 << 62).as(LavinMQ::SortableJSON)] +
                                   items + [PageSpecOther.new("five", 5_u64)]
        c = PageSpecController.new(s)
        {"n" => ["max", "item0", "item1"], "nested.v" => ["max", "item7", "item4"]}.each do |key, names|
          body = page_spec_get(c, "page=1&page_size=3&sort=#{key}&sort_reverse=true")
          body["items"].as_a.map(&.["name"]).should eq names
        end
        body = page_spec_get(c, "page=2&page_size=3&sort=n")
        body["items"].as_a.map(&.["name"]).should eq ["item6", "item5", "item4"]
        page_spec_get(c, "page=3&page_size=3&sort=n")["items"][0]["name"].should eq "five"
        page_spec_get(c, "page=1&page_size=1&sort=label")["items"][0]["name"].should eq "max"
      end
    end

    it "rejects invalid sort keys" do
      with_amqp_server do |s|
        PageSpecController.items = items
        c = PageSpecController.new(s)
        page_spec_get(c, "page=1&sort=list")["reason"].should eq "Can't sort on type Array(String)"
        page_spec_get(c, "page=1&sort=name.x")["reason"].should eq "Sort key name.x is not valid"
        page_spec_get(c, "page=1&sort=missing.x")["reason"].should eq "Sort key missing.x is not valid"
      end
    end
  end
end
