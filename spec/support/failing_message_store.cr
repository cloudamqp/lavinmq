class LavinMQ::MessageStore
  property raise_on_delete_after : Int32? = nil
  property? raise_store_error_on_delete = false
  @spec_delete_count = 0

  def delete(sp) : Nil
    if after = @raise_on_delete_after
      raise IO::Error.new("spec: injected message store delete failure") if @spec_delete_count >= after
      @spec_delete_count += 1
    end
    if @raise_store_error_on_delete
      raise Error.new(@segments[sp.segment], cause: IO::Error.new("spec: injected ack write failure"))
    end
    previous_def
  end
end
